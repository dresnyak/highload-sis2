package httpserver_test

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func post(t *testing.T, url, body string, headers ...string) (*http.Response, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp, out
}

func TestRESTUsers(t *testing.T) {
	srv := newServer(t)
	creds := `{"email":"Dana@Example.com","password":"correct horse"}`

	resp, created := post(t, srv.URL+"/v1/users", creds)
	if resp.StatusCode != http.StatusCreated || created["email"] != "dana@example.com" {
		t.Fatalf("register: %d %v", resp.StatusCode, created)
	}
	if _, leaked := created["password_hash"]; leaked {
		t.Fatal("password hash is returned to the client")
	}
	userID := int64(created["id"].(float64))
	if userID < 100000001 {
		t.Fatalf("user id %d overlaps the seeded range", userID)
	}

	resp, _ = post(t, srv.URL+"/v1/users", `{"email":"dana@example.com","password":"another one"}`)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("duplicate email: %d, want 409", resp.StatusCode)
	}
	resp, _ = post(t, srv.URL+"/v1/users", `{"email":"eve@example.com","password":"short"}`)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("short password: %d, want 400", resp.StatusCode)
	}

	resp, wrong := post(t, srv.URL+"/v1/auth/login", `{"email":"dana@example.com","password":"wrong pass"}`)
	_, unknown := post(t, srv.URL+"/v1/auth/login", `{"email":"nobody@example.com","password":"wrong pass"}`)
	if resp.StatusCode != http.StatusUnauthorized || wrong["detail"] != unknown["detail"] {
		t.Fatalf("login failures must look the same: %d %v vs %v", resp.StatusCode, wrong, unknown)
	}

	resp, login := post(t, srv.URL+"/v1/auth/login", creds)
	if resp.StatusCode != http.StatusOK || login["token_type"] != "Bearer" {
		t.Fatalf("login: %d %v", resp.StatusCode, login)
	}
	token := login["access_token"].(string)

	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/users/me", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	meResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var me map[string]any
	_ = json.NewDecoder(meResp.Body).Decode(&me)
	meResp.Body.Close()
	if meResp.StatusCode != http.StatusOK || int64(me["id"].(float64)) != userID {
		t.Fatalf("me: %d %v", meResp.StatusCode, me)
	}

	resp, task := post(t, srv.URL+"/v1/tasks", `{"title":"first task"}`,
		"Authorization", "Bearer "+token, "Idempotency-Key", uuid.NewString())
	if resp.StatusCode != http.StatusCreated || int64(task["user_id"].(float64)) != userID {
		t.Fatalf("create task with login token: %d %v", resp.StatusCode, task)
	}

	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/v1/users/me", nil)
	noToken, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	noToken.Body.Close()
	if noToken.StatusCode != http.StatusUnauthorized {
		t.Fatalf("me without token: %d, want 401", noToken.StatusCode)
	}
}
