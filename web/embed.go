// Package web embeds the static admin panel assets served by the gateway.
package web

import _ "embed"

var (
	//go:embed panel.html
	Panel []byte

	//go:embed accounts.js
	AccountsJS []byte

	//go:embed qr.js
	QRLib []byte

	//go:embed captcha.html
	CaptchaPage []byte

	//go:embed sms_login.html
	SMSLoginPage []byte

	//go:embed daily_claim.html
	DailyClaimPage []byte
)
