package main

import (
	"encoding/json"
	"testing"
)

func TestRepositoryRecord(t *testing.T) {
	text := "Slack context: {\"name\":\"Jess\"}\nC:\\work\\test 🌊"
	body, _ := json.Marshal(map[string]string{"text": text})
	data, err := repositoryRecord(body, "team \"north\"")
	if err != nil {
		t.Fatal(err)
	}
	var rec struct {
		Body     struct{ Text string }
		Group    string
		Attempts int
	}
	if json.Unmarshal(data, &rec) != nil || rec.Body.Text != text || rec.Group != "team \"north\"" || rec.Attempts != 0 {
		t.Fatal(string(data))
	}
	if _, err = repositoryRecord([]byte(`{}{}`), ""); err == nil {
		t.Fatal("accepted multiple values")
	}
}
