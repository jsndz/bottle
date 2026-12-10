package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

func sendJSONRequest(method, url string, body []byte) (int, []byte, error) {
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return resp.StatusCode, data, err
}

func sendAndRequireOK(method, url string, body []byte) ([]byte, error) {
	status, data, err := sendJSONRequest(method, url, body)
	if err != nil {
		return nil, err
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("server returned %d: %s", status, strings.TrimSpace(string(data)))
	}
	return data, nil
}

func decodeResourceItems[T any](single bool, body []byte) []T {
	if single {
		var item T
		if json.Unmarshal(body, &item) == nil {
			return []T{item}
		}
		return nil
	}
	var list struct {
		Items []T `json:"items"`
	}
	if json.Unmarshal(body, &list) == nil {
		return list.Items
	}
	return nil
}
