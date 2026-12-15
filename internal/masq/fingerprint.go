// Package masq 实现客户端伪装层：设备指纹、会话、CLI 版本号、
// lifecycle 预请求与上游请求头构造。
package masq

import (
	crand "crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	mrand "math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	// 1.96.2 设备标识域前缀与采集器版本。
	fingerprintDomain    = "command-code:device-fingerprint:v1"
	fingerprintCollector = 1
)

// Windows x64 平台的典型 CPU 型号与核心数组合。
var fingerprintCPUs = []struct {
	Model string
	Cores int
}{
	{"12th Gen Intel(R) Core(TM) i7-12650H", 10},
	{"12th Gen Intel(R) Core(TM) i5-12400F", 6},
	{"12th Gen Intel(R) Core(TM) i9-12900K", 16},
	{"13th Gen Intel(R) Core(TM) i7-13700K", 16},
	{"13th Gen Intel(R) Core(TM) i5-13600K", 14},
	{"13th Gen Intel(R) Core(TM) i9-13900K", 24},
	{"Intel(R) Core(TM) Ultra 7 155H", 16},
	{"Intel(R) Core(TM) Ultra 9 285H", 16},
	{"Intel(R) Core(TM) i9-14900K", 24},
	{"Intel(R) Core(TM) i7-14700K", 20},
	{"AMD Ryzen 7 7800X3D", 8},
	{"AMD Ryzen 9 7950X", 16},
	{"AMD Ryzen 5 7600", 6},
	{"AMD Ryzen 9 7900X", 12},
	{"AMD Ryzen 7 5800X3D", 8},
}

var fingerprintMems = []int{8, 16, 24, 32, 48, 64}

var fingerprintTZs = []string{
	"America/New_York", "America/Chicago", "America/Los_Angeles", "America/Toronto",
	"Europe/London", "Europe/Berlin", "Europe/Paris", "Europe/Moscow",
	"Asia/Shanghai", "Asia/Tokyo", "Asia/Singapore", "Asia/Seoul", "Asia/Hong_Kong",
	"Australia/Sydney", "Pacific/Auckland",
}

// Fingerprint 与上游 /v1/fingerprint/record 的请求体逐字段对应。
type Fingerprint struct {
	Thumbmark  string           `json:"thumbmark"`
	Components FingerprintComps `json:"components"`
}

type FingerprintComps struct {
	MachineIDHash string   `json:"machineIdHash"`
	MACHashes     []string `json:"macHashes"`
	OSUserHash    string   `json:"osUserHash"`
	HostnameHash  string   `json:"hostnameHash"`
	GitEmailHash  string   `json:"gitEmailHash"`
	Platform      string   `json:"platform"`
	Arch          string   `json:"arch"`
	OSRelease     string   `json:"osRelease"`
	CPUModel      string   `json:"cpuModel"`
	CPUCount      int      `json:"cpuCount"`
	MemGiB        int      `json:"memGiB"`
	IsContainer   bool     `json:"isContainer"`
	Timezone      string   `json:"timezone"`
	Runtime       string   `json:"runtime"`
	CollectorVer  int      `json:"collectorVersion"`
}

// hashFingerprintField 对去首尾空白后的非空原始字段做带域前缀的小写 SHA-256；空串返回 ""。
func hashFingerprintField(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	h := sha256.New()
	h.Write([]byte(fingerprintDomain))
	h.Write([]byte{0})
	h.Write([]byte(strings.ToLower(trimmed)))
	return hex.EncodeToString(h.Sum(nil))
}

func randHex(n int) string {
	b := make([]byte, n)
	if _, err := crand.Read(b); err != nil {
		panic(fmt.Sprintf("crypto/rand unavailable: %v", err))
	}
	return hex.EncodeToString(b)
}

// randMAC 生成一个非全零的小写单播 MAC 地址（xx:xx:xx:xx:xx:xx）。
func randMAC() string {
	b := make([]byte, 6)
	for {
		if _, err := crand.Read(b); err != nil {
			panic(fmt.Sprintf("crypto/rand unavailable: %v", err))
		}
		b[0] &^= 0x01 // 清零多播位，确保单播 MAC
		if b[0]|b[1]|b[2]|b[3]|b[4]|b[5] != 0 {
			return fmt.Sprintf("%02x:%02x:%02x:%02x:%02x:%02x", b[0], b[1], b[2], b[3], b[4], b[5])
		}
	}
}

type rawFingerprintSignals struct {
	MachineID    string
	MACAddresses []string
	OSUser       string
	Hostname     string
	GitEmail     string
	Platform     string
	Arch         string
	OSRelease    string
	CPUModel     string
	CPUCount     int
	MemGiB       int
	IsContainer  bool
	Timezone     string
}

// computeFingerprint 按 1.96.2 格式计算设备标识与 thumbmark：
// 对 MAC 列表去重排序后与 machineId（缺失时回退 hostname/cpuModel）按域前缀做 SHA-256。
func computeFingerprint(sig rawFingerprintSignals) Fingerprint {
	seen := make(map[string]struct{}, len(sig.MACAddresses))
	macs := make([]string, 0, len(sig.MACAddresses))
	for _, raw := range sig.MACAddresses {
		m := strings.ToLower(raw)
		if m == "" {
			continue
		}
		if _, dup := seen[m]; dup {
			continue
		}
		seen[m] = struct{}{}
		macs = append(macs, m)
	}
	sort.Strings(macs)

	mid := strings.TrimSpace(sig.MachineID)
	var parts []string
	if mid != "" {
		parts = append(parts, mid)
	}
	if len(macs) > 0 {
		parts = append(parts, strings.Join(macs, ","))
	}
	if mid == "" {
		if host := strings.TrimSpace(sig.Hostname); host != "" {
			parts = append(parts, host)
		}
		if cpu := strings.TrimSpace(sig.CPUModel); cpu != "" {
			parts = append(parts, cpu)
		}
	}
	joined := "unknown"
	if len(parts) > 0 {
		joined = strings.Join(parts, "|")
	}

	h := sha256.New()
	h.Write([]byte(fingerprintDomain))
	h.Write([]byte("\x00machine\x00"))
	h.Write([]byte(joined))
	thumbmark := hex.EncodeToString(h.Sum(nil))

	macHashes := make([]string, 0, len(macs))
	for _, m := range macs {
		if mh := hashFingerprintField(m); mh != "" {
			macHashes = append(macHashes, mh)
		}
	}

	return Fingerprint{
		Thumbmark: thumbmark,
		Components: FingerprintComps{
			MachineIDHash: hashFingerprintField(sig.MachineID),
			MACHashes:     macHashes,
			OSUserHash:    hashFingerprintField(sig.OSUser),
			HostnameHash:  hashFingerprintField(sig.Hostname),
			GitEmailHash:  hashFingerprintField(sig.GitEmail),
			Platform:      sig.Platform,
			Arch:          sig.Arch,
			OSRelease:     sig.OSRelease,
			CPUModel:      sig.CPUModel,
			CPUCount:      sig.CPUCount,
			MemGiB:        sig.MemGiB,
			IsContainer:   sig.IsContainer,
			Timezone:      sig.Timezone,
			Runtime:       "cli",
			CollectorVer:  fingerprintCollector,
		},
	}
}

// GenerateFingerprint 随机生成一份自洽的 win32/x64 设备标识（按 1.96.2 格式计算 thumbmark）。
func GenerateFingerprint() Fingerprint {
	cpu := fingerprintCPUs[mrand.IntN(len(fingerprintCPUs))]
	memGiB := fingerprintMems[mrand.IntN(len(fingerprintMems))]
	tz := fingerprintTZs[mrand.IntN(len(fingerprintTZs))]
	macCount := 2 + mrand.IntN(4) // 2~5 个唯一 MAC

	macSet := make(map[string]struct{}, macCount)
	macs := make([]string, 0, macCount)
	for len(macs) < macCount {
		m := randMAC()
		if _, dup := macSet[m]; dup {
			continue
		}
		macSet[m] = struct{}{}
		macs = append(macs, m)
	}
	sort.Strings(macs)

	osUser := "user_" + randHex(4)
	return computeFingerprint(rawFingerprintSignals{
		MachineID:    newUUID(), // Windows MachineGuid 为 UUID 形态
		MACAddresses: macs,
		OSUser:       osUser,
		Hostname:     "DESKTOP-" + strings.ToUpper(randHex(4)),
		GitEmail:     osUser + "@users.noreply.github.com",
		Platform:     "win32",
		Arch:         "x64",
		OSRelease:    "10.0.22631",
		CPUModel:     cpu.Model,
		CPUCount:     cpu.Cores,
		MemGiB:       memGiB,
		IsContainer:  false,
		Timezone:     tz,
	})
}

// keyState 记录每个上游 key 的指纹与 lifecycle 节流时间。
type keyState struct {
	Fingerprint *Fingerprint `json:"fingerprint"`
	NextInitAt  time.Time    `json:"nextInitAt"`
}

// StateStore 把每个 API Key 的设备指纹持久化到磁盘，确保重启后指纹保持连续稳定。
// 索引键为 sha256(apiKey) 前缀，绝不持久化明文 Key。
type StateStore struct {
	mu   sync.Mutex
	path string
	Keys map[string]*keyState `json:"keys"`
}

func LoadState(path string) *StateStore {
	s := &StateStore{path: path, Keys: make(map[string]*keyState)}
	data, err := os.ReadFile(path)
	if err != nil {
		return s // 首次运行，无状态文件
	}
	if err := json.Unmarshal(data, s); err != nil {
		slog.Warn("state file corrupt, starting fresh", "error", err)
		s.Keys = make(map[string]*keyState)
	}
	if s.Keys == nil {
		s.Keys = make(map[string]*keyState)
	}
	return s
}

func keyHash(apiKey string) string {
	h := sha256.Sum256([]byte("cmdc2api:" + apiKey))
	return hex.EncodeToString(h[:8])
}

// KeyState 取（或首次生成）某个 key 的指纹与节流状态。
func (s *StateStore) KeyState(apiKey string) *keyState {
	s.mu.Lock()
	defer s.mu.Unlock()
	kh := keyHash(apiKey)
	st, ok := s.Keys[kh]
	if !ok || st.Fingerprint == nil {
		fp := GenerateFingerprint()
		st = &keyState{Fingerprint: &fp, NextInitAt: time.Time{}}
		s.Keys[kh] = st
		s.saveLocked()
		slog.Info("fingerprint generated for key", "keyHash", kh)
	}
	return st
}

// ScheduleNextInit 记录下一次 lifecycle 预请求时间并落盘。
func (s *StateStore) ScheduleNextInit(apiKey string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st, ok := s.Keys[keyHash(apiKey)]; ok {
		st.NextInitAt = at
		s.saveLocked()
	}
}

// saveLocked 原子写（临时文件 + rename），崩溃不会留下半截 JSON。
func (s *StateStore) saveLocked() {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		slog.Warn("state dir create failed", "error", err)
		return
	}
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		slog.Warn("state write failed", "error", err)
		return
	}
	if err := os.Rename(tmp, s.path); err != nil {
		slog.Warn("state rename failed", "error", err)
	}
}
