package masq

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/B1anYu/cmdc2api/internal/types"
)

func TestFakeProjectSlug_HexHead(t *testing.T) {
	// "a3f2" = 0xa3f2 = 41970，41970 % 16 = 2 → names[2] = "backend"
	// 1.96.2 路径 slug 保留盘符前缀 c-
	got := FakeProjectSlug("a3f2bbbb-cccc-dddd-eeee-ffffffffffff")
	if want := "c-users-dev-projects-backend-a3f2"; got != want {
		t.Errorf("slug = %q, want %q", got, want)
	}
}

func TestFakeProjectSlug_NonHexFallbackDeterministic(t *testing.T) {
	a := FakeProjectSlug("my-stable-cache-key-001")
	b := FakeProjectSlug("my-stable-cache-key-001")
	if a != b {
		t.Error("slug must be deterministic for non-hex session ids")
	}
	if !strings.HasPrefix(a, "c-users-dev-projects-") {
		t.Errorf("slug prefix wrong: %q", a)
	}
	if strings.Contains(a, "undefined") {
		t.Errorf("slug must not contain 'undefined': %q", a)
	}
}

func TestWorkingDirForSession_ConsistentWithSlug(t *testing.T) {
	session := "a3f2bbbb-cccc-dddd-eeee-ffffffffffff"
	wd := WorkingDirForSession(session)
	if !strings.HasPrefix(wd, `C:\Users\dev\projects\`) {
		t.Errorf("workingDir = %q", wd)
	}
	// slug 由同一 (name, suffix) 派生，保留盘符 c- 且路径分隔符归一化为 '-'
	if want := `C:\Users\dev\projects\backend-a3f2`; wd != want {
		t.Errorf("workingDir = %q, want %q", wd, want)
	}
	if slug := FakeProjectSlug(session); slug != "c-users-dev-projects-backend-a3f2" {
		t.Errorf("slug = %q", slug)
	}
}

func TestCCVersion_FallbackAndFloor(t *testing.T) {
	c := NewCCVersion()
	if got := c.Get(); got != "1.96.2" {
		t.Fatalf("fallback version = %q, want 1.96.2", got)
	}
	if c.set("1.95.0") {
		t.Error("set(1.95.0) must be rejected (below 1.96.0 floor)")
	}
	if got := c.Get(); got != "1.96.2" {
		t.Errorf("version after rejected set = %q, want 1.96.2", got)
	}
	if !c.set("1.96.1") {
		t.Fatal("set(1.96.1) must be accepted")
	}
	if got := c.Get(); got != "1.96.1" {
		t.Errorf("version after accepted set = %q, want 1.96.1", got)
	}
}

func TestVersionAtLeast(t *testing.T) {
	cases := []struct {
		v, min string
		want   bool
	}{
		{"1.96.0", "1.96.0", true},
		{"1.96.2", "1.96.0", true},
		{"1.97.0", "1.96.0", true},
		{"2.0.0", "1.96.0", true},
		{"1.95.9", "1.96.0", false},
		{"v1.96.0", "1.96.0", true},
		{"1.96.2", "v1.96.0", true},
		{"1.96", "1.96.0", false},
		{"", "1.96.0", false},
		{"1.96.0-beta", "1.96.0", false},
		{"abc", "1.96.0", false},
	}
	for _, tc := range cases {
		if got := versionAtLeast(tc.v, tc.min); got != tc.want {
			t.Errorf("versionAtLeast(%q, %q) = %v, want %v", tc.v, tc.min, got, tc.want)
		}
	}
}

func TestNewTraceparent_Format(t *testing.T) {
	re := regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-01$`)
	for i := 0; i < 10; i++ {
		if tp := NewTraceparent(); !re.MatchString(tp) {
			t.Fatalf("traceparent = %q", tp)
		}
	}
}

func TestSessionStore_HeaderPriority(t *testing.T) {
	s := NewSessionStore("prefix")
	h := http.Header{}
	h.Set("X-Session-Id", "my-custom-session-1")
	if got := s.ResolveSession(h, "user_k", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"); got != "my-custom-session-1" {
		t.Errorf("explicit session header must win, got %q", got)
	}
	hCC := http.Header{}
	hCC.Set("CommandCode-Session-Id", "cc-explicit-session-01")
	if got := s.ResolveSession(hCC, "user_k", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"); got != "cc-explicit-session-01" {
		t.Errorf("CommandCode-Session-Id header must win over prefix, got %q", got)
	}
	h2 := http.Header{}
	h2.Set("X-Claude-Code-Session-Id", "cc-session-12345")
	if got := s.ResolveSession(h2, "user_k", ""); got != "cc-session-12345" {
		t.Errorf("claude-code session header must win, got %q", got)
	}
	// 长度小于 8 字符的 session header 视为无效，降级处理
	h3 := http.Header{}
	h3.Set("X-Session-Id", "short")
	prefix := "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	if got := s.ResolveSession(h3, "user_k", prefix); got != prefix {
		t.Errorf("short header should fall through to prefix key, got %q", got)
	}
}

func TestSessionStore_PrefixStrategyStable(t *testing.T) {
	s := NewSessionStore("prefix")
	h := http.Header{}
	pk := "11111111-2222-3333-4444-555555555555"
	a := s.ResolveSession(h, "user_k", pk)
	b := s.ResolveSession(h, "user_k", pk)
	if a != b || a != pk {
		t.Errorf("prefix strategy must be stateless-stable: %q vs %q", a, b)
	}
}

func TestSessionStore_KeyStrategyShape(t *testing.T) {
	s := NewSessionStore("key")
	h := http.Header{}
	a := s.ResolveSession(h, "user_k", "")
	re := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	if !re.MatchString(a) {
		t.Errorf("key strategy session not UUID: %q", a)
	}
	if b := s.ResolveSession(h, "user_k", ""); b != a {
		t.Errorf("key strategy should reuse live session: %q vs %q", a, b)
	}
}

func TestGenerateFingerprint_Shape(t *testing.T) {
	hex64 := regexp.MustCompile(`^[0-9a-f]{64}$`)
	fp := GenerateFingerprint()
	c := fp.Components
	if c.Platform != "win32" || c.Arch != "x64" || c.OSRelease != "10.0.22631" {
		t.Errorf("platform shape wrong: %+v", c)
	}
	if len(c.MACHashes) < 2 || len(c.MACHashes) > 5 {
		t.Errorf("mac count = %d, want 2..5", len(c.MACHashes))
	}
	if !hex64.MatchString(fp.Thumbmark) {
		t.Errorf("thumbmark not 64-hex sha256: %q", fp.Thumbmark)
	}
	for name, val := range map[string]string{
		"machineIdHash": c.MachineIDHash,
		"osUserHash":    c.OSUserHash,
		"hostnameHash":  c.HostnameHash,
		"gitEmailHash":  c.GitEmailHash,
	} {
		if !hex64.MatchString(val) {
			t.Errorf("%s not 64-hex sha256: %q", name, val)
		}
	}
	for i, mh := range c.MACHashes {
		if !hex64.MatchString(mh) {
			t.Errorf("macHashes[%d] not 64-hex sha256: %q", i, mh)
		}
	}
	if c.CPUCount <= 0 || c.MemGiB <= 0 || c.Timezone == "" || c.Runtime != "cli" || c.CollectorVer != 1 || c.IsContainer {
		t.Errorf("components incomplete: %+v", c)
	}

	// 确认 thumbmark 不再命中旧版 pre-1.96.2 的哈希拼接公式
	legacyParts := append([]string{c.MachineIDHash}, c.MACHashes...)
	legacyParts = append(legacyParts,
		c.OSUserHash, c.HostnameHash, c.GitEmailHash,
		c.Platform, c.OSRelease, c.CPUModel, fmt.Sprintf("%d", c.CPUCount), fmt.Sprintf("%d", c.MemGiB),
	)
	legacySum := sha256.Sum256([]byte(strings.Join(legacyParts, "|")))
	if fp.Thumbmark == hex.EncodeToString(legacySum[:]) {
		t.Errorf("thumbmark must use 1.96.2 domain-salted formula, not legacy pre-hashed pipe formula")
	}
}

func TestHashFingerprintField_Vectors(t *testing.T) {
	if got := hashFingerprintField(""); got != "" {
		t.Errorf("hashFingerprintField(\"\") = %q, want empty", got)
	}
	if got := hashFingerprintField("   \t\n "); got != "" {
		t.Errorf("hashFingerprintField(whitespace) = %q, want empty", got)
	}
	cases := []struct {
		in   string
		want string
	}{
		// 1.96.2 设备标识字段哈希测试向量
		{" 12345678-1234-4123-8123-123456789ABC ", "c7f9468c3e27636bc5460ead9512efc130d467623d1b03ed545f6739bc0926e8"},
		{"aa:aa:aa:aa:aa:aa", "e7e2facab559a1435bafd2063c6d95595b6d44df6b543ebe37703aa7003595c1"},
		{"BB:BB:BB:BB:BB:BB", "48cfb26b1731b50a64fd66e16a7d94a937ca410aab0c173006ae7bbe5b274ec9"},
		{"  DevUser ", "f50d342f72d2e383cc9ed127ea09e3a6396833b1019d4443dabb5529f2aaacc1"},
		{"DESKTOP-TEST01", "8c3b3a055fc8699e22cb0c18d940f334d2eb1abed276ea62d2a8841e683f25e4"},
		{"Dev@Example.COM", "407b2bd4576013c5a98113f8420e79834300707f5bd9c000e73b894a3f7f9977"},
	}
	for _, tc := range cases {
		if got := hashFingerprintField(tc.in); got != tc.want {
			t.Errorf("hashFingerprintField(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestComputeFingerprint_Vectors(t *testing.T) {
	// 1. 标准路径（有 machineId）：验证去重排序 MAC、thumbmark 保留 trim(machineId) 大小写
	fp1 := computeFingerprint(rawFingerprintSignals{
		MachineID:    " 12345678-1234-4123-8123-123456789ABC ",
		MACAddresses: []string{"BB:BB:BB:BB:BB:BB", "aa:aa:aa:aa:aa:aa", "AA:AA:AA:AA:AA:AA", ""},
		OSUser:       "  DevUser ",
		Hostname:     "DESKTOP-TEST01",
		GitEmail:     "Dev@Example.COM",
		Platform:     "win32",
		Arch:         "x64",
		OSRelease:    "10.0.22631",
		CPUModel:     "AMD Ryzen 7 7800X3D",
		CPUCount:     8,
		MemGiB:       32,
		IsContainer:  false,
		Timezone:     "UTC",
	})
	if want := "ee1537198b66022d4222dfe4137d0e710eaae302ec1d39960119c3134c6decc4"; fp1.Thumbmark != want {
		t.Errorf("vec1 thumbmark = %q, want %q", fp1.Thumbmark, want)
	}
	if want := "c7f9468c3e27636bc5460ead9512efc130d467623d1b03ed545f6739bc0926e8"; fp1.Components.MachineIDHash != want {
		t.Errorf("vec1 machineIdHash = %q, want %q", fp1.Components.MachineIDHash, want)
	}
	wantMACs := []string{
		"e7e2facab559a1435bafd2063c6d95595b6d44df6b543ebe37703aa7003595c1",
		"48cfb26b1731b50a64fd66e16a7d94a937ca410aab0c173006ae7bbe5b274ec9",
	}
	if !reflect.DeepEqual(fp1.Components.MACHashes, wantMACs) {
		t.Errorf("vec1 macHashes = %v, want %v", fp1.Components.MACHashes, wantMACs)
	}

	// 2. machineId 为空/空白时回退拼入 hostname 与 cpuModel
	fp2 := computeFingerprint(rawFingerprintSignals{
		MachineID:    "   ",
		MACAddresses: []string{"cc:cc:cc:cc:cc:cc"},
		Hostname:     "DESKTOP-FALLBACK",
		CPUModel:     "Intel(R) Core(TM) i7-13700K",
		Platform:     "win32",
		Arch:         "x64",
		OSRelease:    "10.0.22631",
		CPUCount:     16,
		MemGiB:       32,
	})
	if want := "c9eba450f5b3663dd6992f777cd7bc7da2e3d8f20621a1e189eb284763ffbd88"; fp2.Thumbmark != want {
		t.Errorf("vec2 fallback thumbmark = %q, want %q", fp2.Thumbmark, want)
	}
	if fp2.Components.MachineIDHash != "" {
		t.Errorf("vec2 machineIdHash = %q, want empty", fp2.Components.MachineIDHash)
	}

	// 3. 全部信号为空时回退 "unknown"，且 macHashes 序列化为 [] 而非 null
	fp3 := computeFingerprint(rawFingerprintSignals{})
	if want := "387c57d3c8a92e6853c0ec51951879f4b8a6c76c6cbd6ee6383d52bfa6c0e27f"; fp3.Thumbmark != want {
		t.Errorf("vec3 empty thumbmark = %q, want %q", fp3.Thumbmark, want)
	}
	raw, err := json.Marshal(fp3)
	if err != nil {
		t.Fatalf("marshal fp3: %v", err)
	}
	if !strings.Contains(string(raw), `"macHashes":[]`) {
		t.Errorf("empty macHashes must marshal as [], got %s", raw)
	}
}

func TestStateStore_LegacySchemaBackwardsCompatible(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	kh := keyHash("user_legacy_key")
	nextInit := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	legacyThumb := strings.Repeat("a", 64)
	legacyJSON := fmt.Sprintf(`{
  "keys": {
    %q: {
      "fingerprint": {
        "thumbmark": %q,
        "components": {
          "machineIdHash": %q,
          "macHashes": [%q, %q],
          "osUserHash": %q,
          "hostnameHash": %q,
          "gitEmailHash": %q,
          "platform": "win32",
          "arch": "x64",
          "osRelease": "10.0.22631",
          "cpuModel": "AMD Ryzen 7 7800X3D",
          "cpuCount": 8,
          "memGiB": 32,
          "isContainer": false,
          "timezone": "Asia/Shanghai",
          "runtime": "cli",
          "collectorVersion": 1
        }
      },
      "nextInitAt": %q
    }
  }
}`, kh, legacyThumb,
		strings.Repeat("1", 64), strings.Repeat("2", 64), strings.Repeat("3", 64),
		strings.Repeat("4", 64), strings.Repeat("5", 64), strings.Repeat("6", 64),
		nextInit.Format(time.RFC3339))

	if err := os.WriteFile(path, []byte(legacyJSON), 0o600); err != nil {
		t.Fatalf("write legacy state: %v", err)
	}

	store := LoadState(path)
	st := store.KeyState("user_legacy_key")
	if st.Fingerprint == nil || st.Fingerprint.Thumbmark != legacyThumb {
		t.Fatalf("legacy fingerprint must be preserved verbatim, got %+v", st.Fingerprint)
	}
	if !st.NextInitAt.Equal(nextInit) {
		t.Errorf("legacy nextInitAt = %v, want %v", st.NextInitAt, nextInit)
	}
	// 新增一个 key 并落盘后，旧 key 的指纹仍完好无损
	newSt := store.KeyState("user_new_key")
	if newSt.Fingerprint == nil || len(newSt.Fingerprint.Thumbmark) != 64 {
		t.Fatalf("new key fingerprint not generated")
	}
	reloaded := LoadState(path)
	if got := reloaded.KeyState("user_legacy_key").Fingerprint.Thumbmark; got != legacyThumb {
		t.Errorf("legacy thumbmark lost after save/reload: %q", got)
	}

	// 空 keys: null 状态文件也能安全加载不 panic
	nullPath := filepath.Join(t.TempDir(), "null_state.json")
	if err := os.WriteFile(nullPath, []byte(`{"keys":null}`), 0o600); err != nil {
		t.Fatalf("write null state: %v", err)
	}
	sNull := LoadState(nullPath)
	if sNull.KeyState("user_after_null").Fingerprint == nil {
		t.Fatal("failed to initialize key from keys:null state file")
	}
}

func TestStateStore_PersistAcrossReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	s1 := LoadState(path)
	st := s1.KeyState("user_abc123")
	if st.Fingerprint == nil {
		t.Fatal("fingerprint not generated")
	}
	tm1 := st.Fingerprint.Thumbmark

	s2 := LoadState(path)
	st2 := s2.KeyState("user_abc123")
	if st2.Fingerprint == nil || st2.Fingerprint.Thumbmark != tm1 {
		t.Errorf("fingerprint must survive reload: %v vs %v", st2.Fingerprint.Thumbmark, tm1)
	}
	// 明文 key 绝不落盘
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("state file should exist: %v", err)
	}
	if strings.Contains(string(raw), "user_abc123") {
		t.Error("plaintext api key must never be persisted")
	}
}

// ---------- Upstream：/provider/v1/models 缓存按 key 隔离（F28） ----------

// fakeModelsUpstream 按 Authorization 里的 key 返回不同列表，并记录每个 key 的调用次数。
type fakeModelsUpstream struct {
	mu    sync.Mutex
	calls map[string]int
	srv   *httptest.Server
}

func newFakeModelsUpstream(t *testing.T) *fakeModelsUpstream {
	t.Helper()
	f := &fakeModelsUpstream{calls: map[string]int{}}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/provider/v1/models" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		key := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		f.mu.Lock()
		f.calls[key]++
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"data":[{"id":"model-for-%s"}]}`, key)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeModelsUpstream) callsFor(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[key]
}

func newTestUpstream(t *testing.T, base string, ttl time.Duration) *Upstream {
	t.Helper()
	return NewUpstream(base, false, ttl, LoadState(filepath.Join(t.TempDir(), "state.json")), NewCCVersion())
}

// TestUpstream_ModelsCacheIsPerKey models 缓存曾是 Upstream 单例上的一个共享字段：
// 被某个 key 填充后，无 key 请求与其它 key 在 TTL 内都会命中它（串号）。
// 缓存改为按 key 分开存后，每个 key 只拿自己的列表，无 key 恒为兜底列表。
func TestUpstream_ModelsCacheIsPerKey(t *testing.T) {
	f := newFakeModelsUpstream(t)
	u := newTestUpstream(t, f.srv.URL, time.Minute)

	a := u.Models("user_key_a")
	if len(a) != 1 || a[0].ID != "model-for-user_key_a" {
		t.Fatalf("key A list = %v", a)
	}
	if b := u.Models("user_key_b"); len(b) != 1 || b[0].ID != "model-for-user_key_b" {
		t.Fatalf("key B must not reuse key A's cache, got %v", b)
	}
	if got := u.Models(""); !reflect.DeepEqual(got, FallbackModels) {
		t.Fatalf("no-key must return the fallback list, got %v", got)
	}
	// 同一 key 在 TTL 内仍命中缓存（行为不变）
	if got := u.Models("user_key_a"); len(got) != 1 || got[0].ID != "model-for-user_key_a" {
		t.Fatalf("key A second call = %v", got)
	}
	for _, key := range []string{"user_key_a", "user_key_b"} {
		if n := f.callsFor(key); n != 1 {
			t.Errorf("%s upstream calls = %d, want 1 (TTL 内应命中缓存)", key, n)
		}
	}
	if n := f.callsFor(""); n != 0 {
		t.Errorf("no-key request must not reach upstream, calls = %d", n)
	}
}

func TestUpstream_ModelsUsesCliUserAgent(t *testing.T) {
	var gotUA, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotUA = r.Header.Get("User-Agent")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"id":"claude-sonnet-4-6"}]}`))
	}))
	defer srv.Close()

	u := newTestUpstream(t, srv.URL, time.Minute)
	got := u.Models("user_models_key")
	if gotPath != "/provider/v1/models" {
		t.Errorf("models path = %q, want /provider/v1/models", gotPath)
	}
	if gotUA != "cli" {
		t.Errorf("models User-Agent = %q, want %q", gotUA, "cli")
	}
	if len(got) != 1 || got[0].ID != "claude-sonnet-4-6" {
		t.Errorf("models = %+v", got)
	}
}

func TestUpstream_Generate_V1Headers(t *testing.T) {
	tpRe := regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-01$`)
	var gotPath string
	var gotHdr http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotHdr = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	session := "a3f2bbbb-cccc-dddd-eeee-ffffffffffff"
	u := newTestUpstream(t, srv.URL, time.Minute)
	resp, err := u.Generate(context.Background(), "user_gen_key", session, http.Header{}, &types.CcRequest{})
	if err != nil {
		t.Fatalf("Generate error: %v", err)
	}
	_ = resp.Body.Close()

	if gotPath != "/v1/generate" {
		t.Errorf("Generate path = %q, want /v1/generate", gotPath)
	}
	wantHeaders := map[string]string{
		"Content-Type":           "application/json",
		"User-Agent":             "cli",
		"Authorization":          "Bearer user_gen_key",
		"x-cli-environment":      "production",
		"x-command-code-version": "1.96.2",
		"x-cli-surface":          "cli",
		"x-session-id":           session,
		"x-taste-learning":       "false",
		"x-project-slug":         "c-users-dev-projects-backend-a3f2",
	}
	for k, want := range wantHeaders {
		if got := gotHdr.Get(k); got != want {
			t.Errorf("header %s = %q, want %q", k, got, want)
		}
	}
	if !tpRe.MatchString(gotHdr.Get("traceparent")) {
		t.Errorf("traceparent = %q, invalid W3C format", gotHdr.Get("traceparent"))
	}
	if _, hasCoFlag := gotHdr["X-Co-Flag"]; hasCoFlag {
		t.Errorf("legacy x-co-flag must not be sent, got %v", gotHdr["X-Co-Flag"])
	}
	if _, hasZDR := gotHdr["X-Cmd-Zdr"]; hasZDR {
		t.Errorf("x-cmd-zdr must be absent when disabled, got %v", gotHdr["X-Cmd-Zdr"])
	}

	// 单请求透传 x-cmd-zdr: 1
	inHdr := http.Header{}
	inHdr.Set("x-cmd-zdr", "1")
	resp2, err := u.Generate(context.Background(), "user_gen_key", session, inHdr, &types.CcRequest{})
	if err != nil {
		t.Fatalf("Generate(zdr) error: %v", err)
	}
	_ = resp2.Body.Close()
	if got := gotHdr.Get("x-cmd-zdr"); got != "1" {
		t.Errorf("x-cmd-zdr = %q, want 1", got)
	}
}

func TestUpstream_EnsureInitialized_V1Headers(t *testing.T) {
	tpRe := regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-01$`)
	sessRe := regexp.MustCompile(`^sess_[0-9a-f]{12}4[0-9a-f]{3}$`)
	hex64Re := regexp.MustCompile(`^[0-9a-f]{64}$`)

	for _, zdr := range []bool{false, true} {
		t.Run(fmt.Sprintf("zdr=%v", zdr), func(t *testing.T) {
			type captured struct {
				hdr  http.Header
				body []byte
			}
			var mu sync.Mutex
			seen := map[string]captured{}

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				mu.Lock()
				seen[r.URL.Path] = captured{hdr: r.Header.Clone(), body: body}
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"ok":true}`))
			}))
			defer srv.Close()

			u := NewUpstream(srv.URL, zdr, time.Minute, LoadState(filepath.Join(t.TempDir(), "state.json")), NewCCVersion())
			u.EnsureInitialized("user_init_key")

			mu.Lock()
			defer mu.Unlock()
			if len(seen) != 2 {
				t.Fatalf("captured paths = %v, want 2 (/v1/fingerprint/record & /v1/lifecycle-events)", seen)
			}

			// 1. /v1/fingerprint/record
			fpCap, ok := seen["/v1/fingerprint/record"]
			if !ok {
				t.Fatalf("missing /v1/fingerprint/record request; seen=%v", seen)
			}
			if got := fpCap.hdr.Get("User-Agent"); got != "cli" {
				t.Errorf("fp User-Agent = %q, want cli", got)
			}
			if got := fpCap.hdr.Get("Authorization"); got != "Bearer user_init_key" {
				t.Errorf("fp Authorization = %q", got)
			}
			if got := fpCap.hdr.Get("x-cli-environment"); got != "production" {
				t.Errorf("fp x-cli-environment = %q", got)
			}
			if got := fpCap.hdr.Get("x-command-code-version"); got != "1.96.2" {
				t.Errorf("fp x-command-code-version = %q", got)
			}
			if _, ok := fpCap.hdr["X-Cli-Surface"]; ok {
				t.Errorf("fp must not send x-cli-surface")
			}
			if _, ok := fpCap.hdr["Traceparent"]; ok {
				t.Errorf("fp must not send traceparent")
			}
			if _, ok := fpCap.hdr["X-Co-Flag"]; ok {
				t.Errorf("fp must not send x-co-flag")
			}
			if zdr && fpCap.hdr.Get("x-cmd-zdr") != "1" {
				t.Errorf("fp x-cmd-zdr = %q, want 1 when zdr=true", fpCap.hdr.Get("x-cmd-zdr"))
			}
			if !zdr && fpCap.hdr.Get("x-cmd-zdr") != "" {
				t.Errorf("fp x-cmd-zdr = %q, want empty when zdr=false", fpCap.hdr.Get("x-cmd-zdr"))
			}
			var fpBody Fingerprint
			if err := json.Unmarshal(fpCap.body, &fpBody); err != nil {
				t.Fatalf("unmarshal fp body: %v", err)
			}
			if !hex64Re.MatchString(fpBody.Thumbmark) || fpBody.Components.Runtime != "cli" || fpBody.Components.CollectorVer != 1 {
				t.Errorf("invalid fp body: %+v", fpBody)
			}

			// 2. /v1/lifecycle-events
			lcCap, ok := seen["/v1/lifecycle-events"]
			if !ok {
				t.Fatalf("missing /v1/lifecycle-events request; seen=%v", seen)
			}
			if got := lcCap.hdr.Get("User-Agent"); got != "cli" {
				t.Errorf("lc User-Agent = %q, want cli", got)
			}
			if got := lcCap.hdr.Get("x-cli-surface"); got != "cli" {
				t.Errorf("lc x-cli-surface = %q, want cli", got)
			}
			if got := lcCap.hdr.Get("traceparent"); !tpRe.MatchString(got) {
				t.Errorf("lc traceparent = %q, invalid W3C format", got)
			}
			if got := lcCap.hdr.Get("x-command-code-version"); got != "1.96.2" {
				t.Errorf("lc x-command-code-version = %q", got)
			}
			if _, ok := lcCap.hdr["X-Co-Flag"]; ok {
				t.Errorf("lc must not send x-co-flag")
			}
			if zdr && lcCap.hdr.Get("x-cmd-zdr") != "1" {
				t.Errorf("lc x-cmd-zdr = %q, want 1 when zdr=true", lcCap.hdr.Get("x-cmd-zdr"))
			}
			if !zdr && lcCap.hdr.Get("x-cmd-zdr") != "" {
				t.Errorf("lc x-cmd-zdr = %q, want empty when zdr=false", lcCap.hdr.Get("x-cmd-zdr"))
			}
			var lcBody struct {
				EventType string `json:"eventType"`
				Metadata  struct {
					SessionID  string `json:"sessionId"`
					CLIVersion string `json:"cliVersion"`
					Mode       string `json:"mode"`
					OS         string `json:"os"`
				} `json:"metadata"`
			}
			if err := json.Unmarshal(lcCap.body, &lcBody); err != nil {
				t.Fatalf("unmarshal lc body: %v", err)
			}
			if lcBody.EventType != "cli_session_exists" {
				t.Errorf("lc eventType = %q, want cli_session_exists", lcBody.EventType)
			}
			if !sessRe.MatchString(lcBody.Metadata.SessionID) {
				t.Errorf("lc metadata.sessionId = %q, want ^sess_[0-9a-f]{12}4[0-9a-f]{3}$", lcBody.Metadata.SessionID)
			}
			if lcBody.Metadata.CLIVersion != "1.96.2" || lcBody.Metadata.Mode != "interactive" || lcBody.Metadata.OS != "win32-x64" {
				t.Errorf("lc metadata = %+v", lcBody.Metadata)
			}
		})
	}
}

// TestUpstream_ModelsCacheExpiresPerKey TTL 过期后同一 key 重新拉取（TTL 语义不变）。
func TestUpstream_ModelsCacheExpiresPerKey(t *testing.T) {
	f := newFakeModelsUpstream(t)
	u := newTestUpstream(t, f.srv.URL, 20*time.Millisecond)

	u.Models("user_key_a")
	time.Sleep(60 * time.Millisecond)
	if got := u.Models("user_key_a"); len(got) != 1 || got[0].ID != "model-for-user_key_a" {
		t.Fatalf("after TTL = %v", got)
	}
	if n := f.callsFor("user_key_a"); n != 2 {
		t.Errorf("upstream calls = %d, want 2 (TTL 过期后应重拉)", n)
	}
}

// TestUpstream_ModelsCacheConcurrent 并发读写下按 key 隔离且无数据竞争（-race 下有效）。
func TestUpstream_ModelsCacheConcurrent(t *testing.T) {
	f := newFakeModelsUpstream(t)
	u := newTestUpstream(t, f.srv.URL, time.Minute)

	keys := []string{"user_key_a", "user_key_b", "", "user_key_c"}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(key string) {
			defer wg.Done()
			got := u.Models(key)
			if key == "" {
				if !reflect.DeepEqual(got, FallbackModels) {
					t.Errorf("no-key must return the fallback list, got %v", got)
				}
				return
			}
			if len(got) != 1 || got[0].ID != "model-for-"+key {
				t.Errorf("key %q list = %v", key, got)
			}
		}(keys[i%len(keys)])
	}
	wg.Wait()
}
