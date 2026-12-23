package live

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"time"

	"trade/shadow/internal/catalyst"
)

type client struct {
	catalysts *catalyst.Engine
	secAgent  string
	db        *sql.DB
	http      *http.Client
}

func newClient(db *sql.DB, _ string) (*client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = 16
	if proxy := os.Getenv("TFF_HTTP_PROXY"); proxy != "" {
		address, err := url.Parse(proxy)
		if err != nil {
			return nil, errors.New("invalid proxy")
		}
		transport.Proxy = http.ProxyURL(address)
	}
	return &client{
		db:       db,
		secAgent: first(os.Getenv("TFF_SEC_USER_AGENT"), "tff/1.0"),
		http: &http.Client{
			Transport: transport,
			Timeout:   10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

type frame struct {
	arrival     time.Time
	Code, Event string
	Arg         map[string]string
	Data        []json.RawMessage
}

func (api *client) get(ctx context.Context, resource string, query url.Values) ([]json.RawMessage, error) {
	if _, allowed := getResources[resource]; !allowed {
		return nil, errors.New("unsupported public resource")
	}
	path := "/api/v5/" + resource
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://www.okx.com"+path, nil)
	if err != nil {
		return nil, errors.New("invalid request")
	}
	request.Header.Set("User-Agent", api.secAgent)
	response, err := api.http.Do(request)
	if err != nil {
		return nil, fmt.Errorf("%s network error", resource)
	}
	defer response.Body.Close()
	var envelope struct {
		Code string
		Msg  string
		Data json.RawMessage
	}
	decoder := json.NewDecoder(io.LimitReader(response.Body, 8<<20))
	if err := decoder.Decode(&envelope); err != nil || response.StatusCode != http.StatusOK || envelope.Code != "0" {
		return nil, fmt.Errorf("%s HTTP %d OKX %s", resource, response.StatusCode, envelope.Code)
	}
	if len(envelope.Data) == 0 {
		return []json.RawMessage{}, nil
	}
	if envelope.Data[0] == '{' && (resource == "market/index-components" || resource == "rubik/stat/trading-data/support-coin") {
		return []json.RawMessage{envelope.Data}, nil
	}
	var rows []json.RawMessage
	if json.Unmarshal(envelope.Data, &rows) != nil {
		return nil, fmt.Errorf("%s invalid data", resource)
	}
	return rows, nil
}
