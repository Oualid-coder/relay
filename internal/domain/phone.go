package domain

import "strings"

// ValidatePhone checks that phone is in E.164 format: a "+" followed by 7 to
// 15 digits, the first of which is not zero.
func ValidatePhone(phone string) error {
	if len(phone) < 8 || len(phone) > 16 || phone[0] != '+' || phone[1] == '0' {
		return ErrInvalidPhone
	}
	for _, r := range phone[1:] {
		if r < '0' || r > '9' {
			return ErrInvalidPhone
		}
	}
	return nil
}

// MaskPhone hides the middle of a phone number so it can be logged.
func MaskPhone(phone string) string {
	if len(phone) <= 6 {
		return "****"
	}
	return phone[:4] + strings.Repeat("*", len(phone)-6) + phone[len(phone)-2:]
}
