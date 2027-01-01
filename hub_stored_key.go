package panewire

import "fmt"

// storedKeyBytes is the bytes of an event_key value, whether bound
// (sqlDialect.storedKey) or read back: SQLite holds text and MySQL bytes, so
// comparing two of them compares their bytes.
func storedKeyBytes(v any) []byte {
	switch v := v.(type) {
	case []byte:
		return v
	case string:
		return []byte(v)
	default:
		return []byte(fmt.Sprint(v))
	}
}
