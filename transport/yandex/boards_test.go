package yandex

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

func TestBoardsPostAPISurfacesJSONErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"error":{"code":250,"description":"Presentation not found"}}`))
	}))
	defer srv.Close()

	old := boardsOrigin
	boardsOrigin = srv.URL
	defer func() { boardsOrigin = old }()

	tr := NewBoardsTransport("https://boards.yandex.ru/whiteboard/?hash=c75fc2d3b918219f0439e7bc6d208494", transport.DefaultConfig())
	err := tr.postAPI(srv.Client(), "c75fc2d3b918219f0439e7bc6d208494", "request-guest-token", map[string]string{"hash": "h"})
	if err == nil || !strings.Contains(err.Error(), "250") || !strings.Contains(err.Error(), "Presentation not found") {
		t.Fatalf("expected error 250 Presentation not found, got %v", err)
	}
}

func TestBoardsGetAllowCaptchaFollowsAuthRedirects(t *testing.T) {
	hops := 0
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/whiteboard/":
			hops++
			if hops == 1 {
				http.Redirect(w, r, srv.URL+"/auth-step", http.StatusFound)
				return
			}
			w.WriteHeader(http.StatusOK)
		case "/auth-step":
			hops++
			http.SetCookie(w, &http.Cookie{Name: "token", Value: "signed-in-jwt", Path: "/"})
			http.Redirect(w, r, srv.URL+"/whiteboard/?hash=abc", http.StatusFound)
		case "/captcha":
			http.Redirect(w, r, "https://boards.yandex.ru/showcaptchafast?retpath=x", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	old := boardsOrigin
	boardsOrigin = srv.URL
	defer func() { boardsOrigin = old }()

	tr := NewBoardsTransport(srv.URL+"/whiteboard/?hash=abc", transport.DefaultConfig())
	client := &http.Client{
		Jar: tr.jar(),
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	if err := tr.getAllowCaptcha(client, srv.URL+"/whiteboard/?hash=abc", "abc"); err != nil {
		t.Fatalf("auth redirect chain failed: %v", err)
	}
	if hops != 3 {
		t.Fatalf("expected 3 hops, got %d", hops)
	}

	if err := tr.getAllowCaptcha(client, srv.URL+"/captcha", "abc"); err != errCaptchaRequired {
		t.Fatalf("expected errCaptchaRequired on captcha redirect, got %v", err)
	}
}

func TestBoardsAuthorizeUsesSignedInTokenCookie(t *testing.T) {
	const hash = "0123456789abcdef0123456789abcdef"
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/whiteboard/":
			http.Redirect(w, r, srv.URL+"/passport-update", http.StatusFound)
		case "/passport-update":
			http.SetCookie(w, &http.Cookie{Name: "token", Value: "eyJhbGciOiJub25lIn0.eyJ1IjoidTEyMyJ9.", Path: "/"})
			http.Redirect(w, r, srv.URL+"/final", http.StatusFound)
		case "/final":
			w.WriteHeader(http.StatusOK)
		case "/api":
			var reqBody struct {
				Action string `json:"action"`
			}
			_ = json.NewDecoder(r.Body).Decode(&reqBody)
			if reqBody.Action == "request-guest-token" {
				_, _ = w.Write([]byte(`{"error":{"code":201,"description":"already signed in"}}`))
				return
			}
			_, _ = w.Write([]byte(`{"presentation":{"properties":{"current_slide":"slide1"}},"socket_servers":[{"ip":"socket.example"}]}`))
		}
	}))
	defer srv.Close()

	old := boardsOrigin
	boardsOrigin = srv.URL
	defer func() { boardsOrigin = old }()

	tr := NewBoardsTransport(srv.URL+"/whiteboard/?hash="+hash, transport.DefaultConfig())
	info, err := tr.authorize(hash, "Guest")
	if err != nil {
		t.Fatalf("authorize with signed-in token failed: %v", err)
	}
	if info.jwt == "" || info.userHash != "u123" || info.wsHost != "socket.example" || info.dashboard != "slide1" {
		t.Fatalf("unexpected info: %+v", info)
	}
}

func TestBoardsApplyCookiesPopulatesBoardsAndYandexDomain(t *testing.T) {
	tr := NewBoardsTransport("https://boards.yandex.ru/whiteboard/?hash=abc", transport.DefaultConfig())
	if err := tr.ApplyCookies(map[string]string{"Session_id": "test-session", "yandexuid": "12345"}); err != nil {
		t.Fatalf("ApplyCookies: %v", err)
	}
	jar := tr.jar()
	for _, raw := range []string{"https://boards.yandex.ru/", "https://passport.yandex.ru/auth/update"} {
		u, _ := url.Parse(raw)
		found := map[string]string{}
		for _, c := range jar.Cookies(u) {
			found[c.Name] = c.Value
		}
		if found["Session_id"] != "test-session" || found["yandexuid"] != "12345" {
			t.Fatalf("%s missing cookies: %v", raw, found)
		}
	}
}

// One board event per batch, and the board's cost is per event: the batches
// are large (see boardsBatchBytes), as a target - a hint this size is above
// the strict limit, so the batcher is free to cut a packet's batch around it.
func TestBoardsWantsLargeBatches(t *testing.T) {
	var hinter transport.BatchSizeHinter = NewBoardsTransport("https://boards.yandex.ru/whiteboard/?hash=abc", transport.DefaultConfig())
	if n := hinter.PreferredBatchBytes(); n != boardsBatchBytes || n <= 4096 {
		t.Fatalf("batch hint %d, want %d", n, boardsBatchBytes)
	}
}
