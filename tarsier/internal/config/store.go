package config

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/dale-tomson/Tarsier/internal/db"
	"github.com/dale-tomson/Tarsier/internal/model"
)

const (
	SectionRetention       = "retention"
	SectionNotifiersPublic = "notifiers_public"
	SectionUpdateCheck     = "update_check"
	SectionIngest          = "ingest"
)

// EditableSections lists the runtime-tunable config sections stored in config.db.
var EditableSections = []string{
	SectionRetention,
	SectionNotifiersPublic,
	SectionUpdateCheck,
	SectionIngest,
}

var (
	// ErrUnknownSection is returned for sections outside the DB-editable allowlist.
	ErrUnknownSection = errors.New("unknown settings section")
	// ErrInvalidSetting is returned when a section payload fails decoding or validation.
	ErrInvalidSetting = errors.New("invalid setting")
)

// PublicNotifiersConfig is the non-secret view of notifiers persisted in config.db.
type PublicNotifiersConfig struct {
	Email   PublicEmailNotifier   `json:"email"`
	Discord PublicDiscordNotifier `json:"discord"`
}

type PublicEmailNotifier struct {
	Enabled  bool     `json:"enabled"`
	SMTPHost string   `json:"smtp_host"`
	SMTPPort int      `json:"smtp_port"`
	Security string   `json:"security"`
	From     string   `json:"from"`
	To       []string `json:"to"`
}

type PublicDiscordNotifier struct {
	Enabled bool   `json:"enabled"`
	Mention string `json:"mention"`
}

// StoredSetting is a raw row from the setting table.
type StoredSetting struct {
	Raw     json.RawMessage
	Version int
	Exists  bool
}

// StoredMeta identifies an overridden section and its revision.
type StoredMeta struct {
	Section string
	Version int
}

// SettingsStore overlays saved config.db sections on top of a YAML/default config.
type SettingsStore struct {
	handle *db.Handle
	clock  model.Clock
}

// NewSettingsStore constructs a SettingsStore backed by the config.db handle.
func NewSettingsStore(handle *db.Handle, clock model.Clock) *SettingsStore {
	if clock == nil {
		clock = model.SystemClock{}
	}
	return &SettingsStore{handle: handle, clock: clock}
}

func isEditableSection(section string) bool {
	for _, s := range EditableSections {
		if s == section {
			return true
		}
	}
	return false
}

func (s *SettingsStore) checkSection(section string) error {
	if !isEditableSection(section) {
		return fmt.Errorf("%w: %q", ErrUnknownSection, section)
	}
	return nil
}

func (s *SettingsStore) checkHandle() error {
	if s == nil || s.handle == nil || s.handle.RO == nil {
		return errors.New("settings store has no database handle")
	}
	return nil
}

// GetStored returns the raw saved row for a section, including its version.
func (s *SettingsStore) GetStored(ctx context.Context, section string) (StoredSetting, error) {
	if err := s.checkSection(section); err != nil {
		return StoredSetting{}, err
	}
	if err := s.checkHandle(); err != nil {
		return StoredSetting{}, err
	}
	var raw string
	var version int
	err := s.handle.RO.QueryRowContext(ctx,
		"SELECT value_json, version FROM setting WHERE section = ?", section).Scan(&raw, &version)
	if errors.Is(err, sql.ErrNoRows) {
		return StoredSetting{}, nil
	}
	if err != nil {
		return StoredSetting{}, fmt.Errorf("read setting %q: %w", section, err)
	}
	return StoredSetting{Raw: json.RawMessage(raw), Version: version, Exists: true}, nil
}

// Get returns the saved JSON payload for a section and whether a row exists.
func (s *SettingsStore) Get(ctx context.Context, section string) (json.RawMessage, bool, error) {
	stored, err := s.GetStored(ctx, section)
	if err != nil {
		return nil, false, err
	}
	return stored.Raw, stored.Exists, nil
}

// StoredMetas returns the sections currently persisted in config.db.
func (s *SettingsStore) StoredMetas(ctx context.Context) ([]StoredMeta, error) {
	if err := s.checkHandle(); err != nil {
		return nil, err
	}
	rows, err := s.handle.RO.QueryContext(ctx,
		"SELECT section, version FROM setting ORDER BY section LIMIT 16")
	if err != nil {
		return nil, fmt.Errorf("list stored settings: %w", err)
	}
	defer rows.Close()

	var out []StoredMeta
	for rows.Next() {
		var m StoredMeta
		if err := rows.Scan(&m.Section, &m.Version); err != nil {
			return nil, fmt.Errorf("scan stored setting: %w", err)
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate stored settings: %w", err)
	}
	return out, nil
}

// Load overlays every saved section onto a copy of base, then validates the result.
func (s *SettingsStore) Load(ctx context.Context, base *Config) (*Config, error) {
	if base == nil {
		return nil, errors.New("base config is nil")
	}
	if err := s.checkHandle(); err != nil {
		return nil, err
	}
	cp := base.Clone()

	rows, err := s.handle.RO.QueryContext(ctx,
		"SELECT section, value_json FROM setting ORDER BY section")
	if err != nil {
		return nil, fmt.Errorf("load settings: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var section, raw string
		if err := rows.Scan(&section, &raw); err != nil {
			return nil, fmt.Errorf("scan setting: %w", err)
		}
		if err := s.checkSection(section); err != nil {
			return nil, err
		}
		if err := applySection(cp, section, []byte(raw)); err != nil {
			return nil, fmt.Errorf("%w: section %q: %v", ErrInvalidSetting, section, err)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate settings: %w", err)
	}
	if err := Validate(cp); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidSetting, err)
	}
	return cp, nil
}

// Save validates and persists a section payload, bumping its version atomically.
func (s *SettingsStore) Save(ctx context.Context, base *Config, section string, raw json.RawMessage) error {
	if err := s.checkSection(section); err != nil {
		return err
	}
	if base == nil {
		return fmt.Errorf("%w: base config is nil", ErrInvalidSetting)
	}
	cp := base.Clone()
	if err := applySection(cp, section, raw); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidSetting, err)
	}
	if err := Validate(cp); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidSetting, err)
	}
	if s.handle == nil || s.handle.Writer == nil {
		return errors.New("settings store has no database writer")
	}
	updatedAt := s.clock.Now().UTC().Unix()
	return s.handle.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO setting (section, value_json, version, updated_at)
			VALUES (?, ?, 1, ?)
			ON CONFLICT(section) DO UPDATE SET
				value_json = excluded.value_json,
				version = setting.version + 1,
				updated_at = excluded.updated_at`,
			section, string(raw), updatedAt)
		if err != nil {
			return fmt.Errorf("save setting %q: %w", section, err)
		}
		return nil
	})
}

// Reset deletes a saved section so the YAML/default value applies again.
func (s *SettingsStore) Reset(ctx context.Context, section string) error {
	if err := s.checkSection(section); err != nil {
		return err
	}
	if s.handle == nil || s.handle.Writer == nil {
		return errors.New("settings store has no database writer")
	}
	return s.handle.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "DELETE FROM setting WHERE section = ?", section)
		if err != nil {
			return fmt.Errorf("reset setting %q: %w", section, err)
		}
		return nil
	})
}

// SectionValue returns the public JSON value of a section from cfg.
func SectionValue(cfg *Config, section string) (json.RawMessage, error) {
	if cfg == nil {
		return nil, errors.New("config is nil")
	}
	var v any
	switch section {
	case SectionRetention:
		v = cfg.Retention
	case SectionNotifiersPublic:
		v = publicNotifiersFrom(cfg)
	case SectionUpdateCheck:
		v = cfg.UpdateCheck
	case SectionIngest:
		v = cfg.Ingest
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnknownSection, section)
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("encode section %q: %w", section, err)
	}
	return raw, nil
}

func publicNotifiersFrom(cfg *Config) PublicNotifiersConfig {
	return PublicNotifiersConfig{
		Email: PublicEmailNotifier{
			Enabled:  cfg.Notifiers.Email.Enabled,
			SMTPHost: cfg.Notifiers.Email.SMTPHost,
			SMTPPort: cfg.Notifiers.Email.SMTPPort,
			Security: cfg.Notifiers.Email.Security,
			From:     cfg.Notifiers.Email.From,
			To:       append([]string(nil), cfg.Notifiers.Email.To...),
		},
		Discord: PublicDiscordNotifier{
			Enabled: cfg.Notifiers.Discord.Enabled,
			Mention: cfg.Notifiers.Discord.Mention,
		},
	}
}

func applySection(cfg *Config, section string, raw json.RawMessage) error {
	switch section {
	case SectionRetention:
		return decodeStrictSetting(raw, &cfg.Retention)
	case SectionNotifiersPublic:
		pub := publicNotifiersFrom(cfg)
		if err := decodeStrictSetting(raw, &pub); err != nil {
			return err
		}
		e := &cfg.Notifiers.Email
		e.Enabled = pub.Email.Enabled
		e.SMTPHost = pub.Email.SMTPHost
		e.SMTPPort = pub.Email.SMTPPort
		e.Security = pub.Email.Security
		e.From = pub.Email.From
		e.To = append([]string(nil), pub.Email.To...)
		d := &cfg.Notifiers.Discord
		d.Enabled = pub.Discord.Enabled
		d.Mention = pub.Discord.Mention
		return nil
	case SectionUpdateCheck:
		return decodeStrictSetting(raw, &cfg.UpdateCheck)
	case SectionIngest:
		return decodeStrictSetting(raw, &cfg.Ingest)
	default:
		return fmt.Errorf("%w: %q", ErrUnknownSection, section)
	}
}

func decodeStrictSetting(data []byte, dst any) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return errors.New("setting payload must be a JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("unexpected trailing JSON data")
	}
	return nil
}
