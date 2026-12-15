package masq

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// CCVersion 周期性从 npm registry 拉取官方 CLI（command-code）的最新版本号，
// 用于 x-command-code-version 头。保持版本号更新以维持拟真特征。
const (
	versionFallback     = "1.96.2" // 仅在 npm registry 不可达时的内置兜底版本
	minSupportedVersion = "1.96.0" // 网关准入下限：低于此版本的请求一律被拒
	versionRefreshEvery = 24 * time.Hour
	versionEndpoint     = "https://registry.npmjs.org/command-code/latest"
)

type CCVersion struct {
	v atomic.Value // string
}

func NewCCVersion() *CCVersion {
	cv := &CCVersion{}
	cv.v.Store(versionFallback)
	return cv
}

func (c *CCVersion) Get() string { return c.v.Load().(string) }

// set 仅在 v 不低于 minSupportedVersion 时写入版本号，返回是否被采用。
// 防止 npm 返回旧镜像或异常版本时把版本降回不获准入的区间。
func (c *CCVersion) set(v string) bool {
	if !versionAtLeast(v, minSupportedVersion) {
		return false
	}
	c.v.Store(v)
	return true
}

// versionAtLeast 判断 v 是否不低于 min：去掉可选前导 "v" 后按 "." 拆分，
// 解析前三段十进制整数比较 major/minor/patch；格式不合法返回 false。
func versionAtLeast(v, min string) bool {
	parse := func(s string) (major, minor, patch int, ok bool) {
		s = strings.TrimPrefix(s, "v")
		parts := strings.Split(s, ".")
		if len(parts) < 3 {
			return 0, 0, 0, false
		}
		var nums [3]int
		for i := range 3 {
			if parts[i] == "" {
				return 0, 0, 0, false
			}
			for _, r := range parts[i] {
				if r < '0' || r > '9' {
					return 0, 0, 0, false
				}
			}
			n, err := strconv.Atoi(parts[i])
			if err != nil {
				return 0, 0, 0, false
			}
			nums[i] = n
		}
		return nums[0], nums[1], nums[2], true
	}
	vmaj, vmin, vpat, vok := parse(v)
	mmaj, mmin, mpat, mok := parse(min)
	if !vok || !mok {
		return false
	}
	if vmaj != mmaj {
		return vmaj > mmaj
	}
	if vmin != mmin {
		return vmin > mmin
	}
	return vpat >= mpat
}

// Start 启动即拉取一次，之后每 24h 刷新；失败静默沿用当前值。
func (c *CCVersion) Start() {
	refresh := func() {
		client := &http.Client{Timeout: 10 * time.Second}
		resp, err := client.Get(versionEndpoint)
		if err != nil {
			slog.Warn("cc version fetch failed, using current", "version", c.Get(), "error", err)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != 200 {
			slog.Warn("cc version fetch non-200", "status", resp.StatusCode)
			return
		}
		var pkg struct {
			Version string `json:"version"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&pkg); err == nil && pkg.Version != "" {
			if c.set(pkg.Version) {
				slog.Info("cc version refreshed", "version", pkg.Version)
			} else {
				slog.Warn("cc version ignored: below minimum supported version",
					"version", pkg.Version, "current", c.Get(), "min", minSupportedVersion)
			}
		}
	}
	go func() {
		refresh()
		t := time.NewTicker(versionRefreshEvery)
		defer t.Stop()
		for range t.C {
			refresh()
		}
	}()
}
