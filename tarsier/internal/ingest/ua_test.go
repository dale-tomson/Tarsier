package ingest

import (
	"strings"
	"testing"
)

var (
	sinkBytes []byte
	sinkInt   int
)

func TestClassifyUA_GoldenCorpus(t *testing.T) {
	cases := []struct {
		name   string
		ua     string
		label  string
		family int
	}{
		// Desktop Chrome
		{"chrome-win-120", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36", "browser:chrome:120.0", UAFamilyBrowser},
		{"chrome-win-121", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36", "browser:chrome:121.0", UAFamilyBrowser},
		{"chrome-mac-119", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36", "browser:chrome:119.0", UAFamilyBrowser},
		{"chrome-linux-118", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/118.0.0.0 Safari/537.36", "browser:chrome:118.0", UAFamilyBrowser},
		{"chrome-100", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/100.0.4896.127 Safari/537.36", "browser:chrome:100.0", UAFamilyBrowser},
		{"chrome-90", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/90.0.4430.212 Safari/537.36", "browser:chrome:90.0", UAFamilyBrowser},
		{"chrome-124", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.6367.78 Safari/537.36", "browser:chrome:124.0", UAFamilyBrowser},
		{"chrome-109", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/109.0.5414.120 Safari/537.36", "browser:chrome:109.0", UAFamilyBrowser},
		{"chrome-116", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/116.0.0.0 Safari/537.36", "browser:chrome:116.0", UAFamilyBrowser},
		{"chrome-122", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36", "browser:chrome:122.0", UAFamilyBrowser},

		// Firefox
		{"firefox-win-121", "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0", "browser:firefox:121.0", UAFamilyBrowser},
		{"firefox-win-115", "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:115.0) Gecko/20100101 Firefox/115.0", "browser:firefox:115.0", UAFamilyBrowser},
		{"firefox-mac-118", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:118.0) Gecko/20100101 Firefox/118.0", "browser:firefox:118.0", UAFamilyBrowser},
		{"firefox-linux-120", "Mozilla/5.0 (X11; Linux x86_64; rv:120.0) Gecko/20100101 Firefox/120.0", "browser:firefox:120.0", UAFamilyBrowser},
		{"firefox-esr-102", "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:102.0) Gecko/20100101 Firefox/102.0", "browser:firefox:102.0", UAFamilyBrowser},
		{"firefox-ubuntu-119", "Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:109.0) Gecko/20100101 Firefox/119.0", "browser:firefox:119.0", UAFamilyBrowser},
		{"firefox-win7-78", "Mozilla/5.0 (Windows NT 6.1; rv:78.0) Gecko/20100101 Firefox/78.0", "browser:firefox:78.0", UAFamilyBrowser},
		{"firefox-mac-121", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:121.0) Gecko/20100101 Firefox/121.0", "browser:firefox:121.0", UAFamilyBrowser},
		{"firefox-aarch64-115", "Mozilla/5.0 (X11; Linux aarch64; rv:115.0) Gecko/20100101 Firefox/115.0", "browser:firefox:115.0", UAFamilyBrowser},

		// Safari
		{"safari-mac-17.2", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15", "browser:safari:17.2", UAFamilyBrowser},
		{"safari-mac-16.6", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/16.6 Safari/605.1.15", "browser:safari:16.6", UAFamilyBrowser},
		{"safari-mac-15.6", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/15.6.1 Safari/605.1.15", "browser:safari:15.6", UAFamilyBrowser},
		{"safari-mac-17.0", "Mozilla/5.0 (Macintosh; Intel Mac OS X 13_6) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15", "browser:safari:17.0", UAFamilyBrowser},
		{"safari-mac-13.1", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_14_6) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/13.1.2 Safari/605.1.15", "browser:safari:13.1", UAFamilyBrowser},
		{"safari-mac-17.1", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.1 Safari/605.1.15", "browser:safari:17.1", UAFamilyBrowser},
		{"safari-mac-17.2.1", "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_2) AppleWebKit/537.36 (KHTML, like Gecko) Version/17.2.1 Safari/605.1.15", "browser:safari:17.2", UAFamilyBrowser},
		{"safari-mac-12.1", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_14_6) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/12.1.2 Safari/605.1.15", "browser:safari:12.1", UAFamilyBrowser},
		{"safari-mac-14.1", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/14.1.2 Safari/605.1.15", "browser:safari:14.1", UAFamilyBrowser},
		{"safari-no-version-token", "Safari/605.1.15", "other:safari/605.1.15", UAFamilyOther},

		// Edge
		{"edge-120", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 Edg/120.0.2210.91", "browser:edge:120.0", UAFamilyBrowser},
		{"edge-119", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36 Edg/119.0.2151.97", "browser:edge:119.0", UAFamilyBrowser},
		{"edge-121", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36 Edg/121.0.2277.83", "browser:edge:121.0", UAFamilyBrowser},
		{"edge-118", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/118.0.0.0 Safari/537.36 Edg/118.0.2088.76", "browser:edge:118.0", UAFamilyBrowser},
		{"edge-122", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36 Edg/122.0.2365.52", "browser:edge:122.0", UAFamilyBrowser},

		// Opera
		{"opera-105", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36 OPR/105.0.0.0", "browser:opera:105.0", UAFamilyBrowser},
		{"opera-104", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/118.0.0.0 Safari/537.36 OPR/104.0.0.0", "browser:opera:104.0", UAFamilyBrowser},
		{"opera-106", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 OPR/106.0.0.0", "browser:opera:106.0", UAFamilyBrowser},
		{"opera-90", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/104.0.0.0 Safari/537.36 OPR/90.0.4430.212", "browser:opera:90.0", UAFamilyBrowser},

		// Android
		{"android-pixel-7", "Mozilla/5.0 (Linux; Android 13; Pixel 7 Build/TQ3A.230805.001) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36", "mobile:android:pixel 7", UAFamilyMobile},
		{"android-pixel-8-pro", "Mozilla/5.0 (Linux; Android 14; Pixel 8 Pro Build/AP2A.240805.005) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Mobile Safari/537.36", "mobile:android:pixel 8 pro", UAFamilyMobile},
		{"android-sm-g973f", "Mozilla/5.0 (Linux; Android 10; SM-G973F Build/QP1A.190711.020) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36", "mobile:android:sm-g973f", UAFamilyMobile},
		{"android-sm-s911b", "Mozilla/5.0 (Linux; Android 13; SM-S911B Build/TP1A.220624.014) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Mobile Safari/537.36", "mobile:android:sm-s911b", UAFamilyMobile},
		{"android-sm-a546e", "Mozilla/5.0 (Linux; Android 13; SM-A546E Build/TP1A.220624.014) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Mobile Safari/537.36", "mobile:android:sm-a546e", UAFamilyMobile},
		{"android-redmi-note-11", "Mozilla/5.0 (Linux; Android 12; Redmi Note 11 Build/SKQ1.211103.001) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/118.0.0.0 Mobile Safari/537.36", "mobile:android:redmi note 11", UAFamilyMobile},
		{"android-m2101k6g", "Mozilla/5.0 (Linux; Android 11; M2101K6G Build/RKQ1.200826.002) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/116.0.0.0 Mobile Safari/537.36", "mobile:android:m2101k6g", UAFamilyMobile},
		{"android-cph2451", "Mozilla/5.0 (Linux; Android 13; CPH2451 Build/TP1A.220905.001) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36", "mobile:android:cph2451", UAFamilyMobile},
		{"android-oneplus-9-pro", "Mozilla/5.0 (Linux; Android 12; OnePlus 9 Pro Build/SKQ1.210216.001) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/117.0.0.0 Mobile Safari/537.36", "mobile:android:oneplus 9 pro", UAFamilyMobile},
		{"android-motorola", "Mozilla/5.0 (Linux; Android 12; Motorola Moto G Build/S3RQS32.20-42-10) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/115.0.0.0 Mobile Safari/537.36", "mobile:android:motorola moto g", UAFamilyMobile},
		{"android-k", "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36", "mobile:android:k", UAFamilyMobile},
		{"android-pixel-8", "Mozilla/5.0 (Linux; Android 14; Pixel 8 Build/AP1A.240405.002) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Mobile Safari/537.36", "mobile:android:pixel 8", UAFamilyMobile},
		{"android-sm-n986b", "Mozilla/5.0 (Linux; Android 11; SM-N986B Build/RP1A.200720.012) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/114.0.0.0 Mobile Safari/537.36", "mobile:android:sm-n986b", UAFamilyMobile},
		{"android-oneplus-a6013", "Mozilla/5.0 (Linux; Android 12; ONEPLUS A6013 Build/SKQ1.210216.001) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/113.0.0.0 Mobile Safari/537.36", "mobile:android:oneplus a6013", UAFamilyMobile},
		{"android-2201117ty", "Mozilla/5.0 (Linux; Android 13; 2201117TY Build/TKQ1.221114.001) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36", "mobile:android:2201117ty", UAFamilyMobile},
		{"android-rmx3630", "Mozilla/5.0 (Linux; Android 14; RMX3630 Build/UKQ1.230924.001) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Mobile Safari/537.36", "mobile:android:rmx3630", UAFamilyMobile},
		{"android-infinix", "Mozilla/5.0 (Linux; Android 10; INFINIX X688B Build/QP1A.190711.020) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/112.0.0.0 Mobile Safari/537.36", "mobile:android:infinix x688b", UAFamilyMobile},
		{"android-cph2381", "Mozilla/5.0 (Linux; Android 13; CPH2381 Build/TP1A.220905.001) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36", "mobile:android:cph2381", UAFamilyMobile},
		{"android-webview", "Mozilla/5.0 (Linux; Android 14; SM-F946B; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/120.0.6099.144 Mobile Safari/537.36", "mobile:android:sm-f946b", UAFamilyMobile},
		{"android-pixel-6a", "Mozilla/5.0 (Linux; Android 12; Pixel 6a Build/SQ3A.220705.004) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/111.0.0.0 Mobile Safari/537.36", "mobile:android:pixel 6a", UAFamilyMobile},
		{"android-motorola-edge-30", "Mozilla/5.0 (Linux; Android 13; motorola edge 30 Build/T1SBS33.140-29-3) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Mobile Safari/537.36", "mobile:android:motorola edge 30", UAFamilyMobile},
		{"android-no-mobile-token", "Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36", "browser:chrome:120.0", UAFamilyBrowser},

		// iOS
		{"ios-iphone-17", "Mozilla/5.0 (iPhone; CPU iPhone OS 17_2 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Mobile/15E148 Safari/604.1", "mobile:ios:iphone", UAFamilyMobile},
		{"ios-iphone-16", "Mozilla/5.0 (iPhone; CPU iPhone OS 16_6 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/16.6 Mobile/15E148 Safari/604.1", "mobile:ios:iphone", UAFamilyMobile},
		{"ios-iphone-15", "Mozilla/5.0 (iPhone; CPU iPhone OS 15_8 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/15.6 Mobile/15E148 Safari/604.1", "mobile:ios:iphone", UAFamilyMobile},
		{"ios-iphone-chrome", "Mozilla/5.0 (iPhone; CPU iPhone OS 17_2 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) CriOS/120.0.6099.119 Mobile/15E148 Safari/604.1", "mobile:ios:iphone", UAFamilyMobile},
		{"ios-ipad-17", "Mozilla/5.0 (iPad; CPU OS 17_2 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Mobile/15E148 Safari/604.1", "mobile:ios:ipad", UAFamilyMobile},
		{"ios-ipad-16", "Mozilla/5.0 (iPad; CPU OS 16_6 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/16.6 Mobile/15E148 Safari/604.1", "mobile:ios:ipad", UAFamilyMobile},
		{"ios-ipad-15", "Mozilla/5.0 (iPad; CPU OS 15_7 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/15.6 Mobile/15E148 Safari/604.1", "mobile:ios:ipad", UAFamilyMobile},
		{"ios-ipad-12", "Mozilla/5.0 (iPad; CPU OS 12_5_7 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/12.1.2 Mobile/15E148 Safari/604.1", "mobile:ios:ipad", UAFamilyMobile},

		// CLI tools
		{"curl-8.4", "curl/8.4.0", "cli:curl:8.4.0", UAFamilyCLI},
		{"curl-7.68", "curl/7.68.0", "cli:curl:7.68.0", UAFamilyCLI},
		{"curl-8.1", "curl/8.1.2", "cli:curl:8.1.2", UAFamilyCLI},
		{"curl-7.88", "curl/7.88.1", "cli:curl:7.88.1", UAFamilyCLI},
		{"wget-1.21", "Wget/1.21.4", "cli:wget:1.21.4", UAFamilyCLI},
		{"wget-1.20", "Wget/1.20.3", "cli:wget:1.20.3", UAFamilyCLI},
		{"wget-1.17", "Wget/1.17.1", "cli:wget:1.17.1", UAFamilyCLI},
		{"wget-args", "Wget/1.21.4 (linux-gnu)", "cli:wget:1.21.4", UAFamilyCLI},
		{"python-requests-2.31", "python-requests/2.31.0", "cli:python-requests:2.31.0", UAFamilyCLI},
		{"python-requests-2.28", "python-requests/2.28.1", "cli:python-requests:2.28.1", UAFamilyCLI},
		{"python-requests-2.25", "python-requests/2.25.1", "cli:python-requests:2.25.1", UAFamilyCLI},
		{"go-http-client-1.1", "Go-http-client/1.1", "cli:go-http-client:1.1", UAFamilyCLI},
		{"go-http-client-2.0", "Go-http-client/2.0", "cli:go-http-client:2.0", UAFamilyCLI},
		{"okhttp-4.12", "okhttp/4.12.0", "cli:okhttp:4.12.0", UAFamilyCLI},
		{"okhttp-3.14", "okhttp/3.14.9", "cli:okhttp:3.14.9", UAFamilyCLI},
		{"axios-1.6", "axios/1.6.2", "cli:axios:1.6.2", UAFamilyCLI},
		{"axios-0.27", "axios/0.27.2", "cli:axios:0.27.2", UAFamilyCLI},
		{"postman-7.36", "PostmanRuntime/7.36.0", "cli:postmanruntime:7.36.0", UAFamilyCLI},
		{"postman-7.32", "PostmanRuntime/7.32.3", "cli:postmanruntime:7.32.3", UAFamilyCLI},

		// Bots
		{"googlebot", "Googlebot/2.1 (+http://www.google.com/bot.html)", "bot:googlebot", UAFamilyBot},
		{"googlebot-compatible", "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)", "bot:googlebot", UAFamilyBot},
		{"googlebot-image", "Googlebot-Image/1.0", "bot:googlebot", UAFamilyBot},
		{"googlebot-news", "Googlebot-News/1.0", "bot:googlebot", UAFamilyBot},
		{"bingbot", "bingbot/2.0 (+http://www.bing.com/bingbot.htm)", "bot:bingbot", UAFamilyBot},
		{"bingbot-compatible", "Mozilla/5.0 (compatible; bingbot/2.0; +http://www.bing.com/bingbot.htm)", "bot:bingbot", UAFamilyBot},
		{"bingbot-plain", "bingbot/2.0; +http://www.bing.com/bingbot.htm", "bot:bingbot", UAFamilyBot},
		{"ahrefsbot", "AhrefsBot/7.0", "bot:bot", UAFamilyBot},
		{"semrushbot", "SemrushBot/7~bl", "bot:bot", UAFamilyBot},
		{"twitterbot", "Twitterbot/1.0", "bot:bot", UAFamilyBot},
		{"slackbot", "Slackbot-LinkExpanding 1.0", "bot:bot", UAFamilyBot},
		{"duckduckbot", "DuckDuckBot/1.0", "bot:bot", UAFamilyBot},
		{"yandexbot", "YandexBot/3.0", "bot:bot", UAFamilyBot},
		{"applebot", "Applebot/0.1", "bot:bot", UAFamilyBot},
		{"discordbot", "Discordbot/2.0", "bot:bot", UAFamilyBot},
		{"yandexbot-compatible", "Mozilla/5.0 (compatible; YandexBot/3.0; +http://yandex.com/bots)", "bot:bot", UAFamilyBot},
		{"crawler", "crawler/1.0", "bot:crawler", UAFamilyBot},
		{"mycrawler", "Mozilla/5.0 (compatible; MyCrawler/1.0)", "bot:crawler", UAFamilyBot},
		{"spider", "spider/2.0", "bot:spider", UAFamilyBot},
		{"myspider", "Mozilla/5.0 (compatible; spider/1.0)", "bot:spider", UAFamilyBot},
		{"bot", "bot/1.0", "bot:bot", UAFamilyBot},
		{"mybot", "MyBot/1.0", "bot:bot", UAFamilyBot},

		// Other and false-positive traps
		{"empty", "", "other:unknown", UAFamilyOther},
		{"whitespace", "   \t ", "other:unknown", UAFamilyOther},
		{"garbage", "!!!@@@###", "other:!!!@@@###", UAFamilyOther},
		{"garbage-word", "garbage", "other:garbage", UAFamilyOther},
		{"robotframework-trap", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) RobotFramework/6.1 Chrome/120.0.0.0 Safari/537.36", "browser:chrome:120.0", UAFamilyBrowser},
		{"irobot-trap", "iRobot/2.0", "other:irobot/2.0", UAFamilyOther},
		{"robotframework-only", "RobotFramework/6.1 (X11; Linux)", "other:robotframework/6.1", UAFamilyOther},
		{"robotics-trap", "robotics-agent/1.0", "other:robotics-agent/1.0", UAFamilyOther},
		{"mozilla-only", "Mozilla/5.0", "other:mozilla/5.0", UAFamilyOther},
		{"custom-agent", "CustomAgent 1.0", "other:customagent", UAFamilyOther},
		{"long-token", "abcdefghijklmnopqrstuvwxyz0123456789", "other:abcdefghijklmnopqrstuvwx", UAFamilyOther},
		{"ten-kb-with-chrome", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 " + strings.Repeat("A", 10240), "browser:chrome:120.0", UAFamilyBrowser},
		{"ten-kb-garbage", strings.Repeat("x", 10240), "other:xxxxxxxxxxxxxxxxxxxxxxxx", UAFamilyOther},
	}

	if len(cases) < 100 {
		t.Fatalf("golden corpus has %d cases, want at least 100", len(cases))
	}

	dst := make([]byte, 0, maxUALabelBytes)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			label, family := ClassifyUA([]byte(tc.ua), dst)
			if string(label) != tc.label {
				t.Fatalf("ClassifyUA(%q) label = %q, want %q", tc.ua, label, tc.label)
			}
			if family != tc.family {
				t.Fatalf("ClassifyUA(%q) family = %d, want %d", tc.ua, family, tc.family)
			}
			if len(label) > maxUALabelBytes {
				t.Fatalf("label length %d exceeds %d", len(label), maxUALabelBytes)
			}
		})
	}
}

func TestClassifyUA_NoAllocs(t *testing.T) {
	ua := []byte("Mozilla/5.0 (Linux; Android 13; Pixel 7 Build/TQ3A.230805.001) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36")
	dst := make([]byte, 0, maxUALabelBytes)
	allocs := testing.AllocsPerRun(100, func() {
		sinkBytes, sinkInt = ClassifyUA(ua, dst)
	})
	if allocs != 0 {
		t.Fatalf("ClassifyUA allocated %.1f times per call, want 0", allocs)
	}
}

func BenchmarkClassifyUA(b *testing.B) {
	uas := [][]byte{
		[]byte("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"),
		[]byte("Mozilla/5.0 (Linux; Android 13; Pixel 7 Build/TQ3A.230805.001) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36"),
		[]byte("curl/8.4.0"),
		[]byte("Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)"),
	}
	dst := make([]byte, 0, maxUALabelBytes)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sinkBytes, sinkInt = ClassifyUA(uas[i%len(uas)], dst)
	}
}
