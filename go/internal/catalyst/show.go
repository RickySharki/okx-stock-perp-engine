package catalyst

import (
	"database/sql"
	"encoding/json"
	"os"
	"strconv"
	"strings"
)

func value(number sql.NullInt64) string {
	if !number.Valid {
		return "-"
	}
	return strconv.FormatInt(number.Int64, 10)
}

func Show(tx *sql.Tx, symbol string, limit int) error {
	query := `SELECT publish_ts_ms,source_ts_ms,received_ts_ms,source,symbol,prepriced,impulse,exhaustion,status,checkpoint,title FROM catalyst_events`
	var args []any
	if symbol != "" {
		query += " WHERE symbol=?"
		args = append(args, symbol)
	}
	rows, err := tx.Query(query+" ORDER BY publish_ts_ms DESC,received_ts_ms DESC,symbol LIMIT ?", append(args, limit)...)
	if err != nil {
		return err
	}
	defer rows.Close()
	items := []any{}
	for rows.Next() {
		var publish, received int64
		var original, pre, impulse, exhaustion sql.NullInt64
		var source, contract, status, title string
		var checkpoint int
		if err = rows.Scan(&publish, &original, &received, &source, &contract, &pre, &impulse, &exhaustion, &status, &checkpoint, &title); err != nil {
			return err
		}
		if original.Valid {
			original.Int64 = publish - original.Int64
		}
		items = append(items, map[string]any{
			"publishTsMs": publish, "sourceTsMs": nullableInt(original), "receivedTsMs": received,
			"source": source, "symbol": strings.TrimSuffix(contract, "-USDT-SWAP"), "prepriced": nullableInt(pre),
			"impulse": nullableInt(impulse), "exhaustion": nullableInt(exhaustion), "status": status,
			"checkpoint": checkpoint, "title": title,
		})
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"ok": true, "command": "catalysts", "items": items})
}

func nullableInt(value sql.NullInt64) any {
	if !value.Valid {
		return nil
	}
	return value.Int64
}
