package main

import (
	"fmt"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestBatchReviewAndSubmit(t *testing.T) {
	a, b := pairNodes(t)
	fixtureNode(t, a, b)
	fixtureNode(t, b, a)
	testShares(a, "bob", map[string]string{"movie/11": "/网盘/电影/星港来信 (2025)", "movie/81": "/网盘/电影/蓝色钟楼 (2023)"})
	b.fetchPeer(t.Context(), "alice", b.cfg.Peers["alice"])
	post := func(route string, values url.Values) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", route, strings.NewReader(values.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		b.transfer(w, r)
		return w
	}
	f := url.Values{"choice": {"alice:movie/11", "alice:movie/99", "alice:movie/81"}, "quality": {"4K", "", "4K"}}
	html := post("/preview", f).Body.String()
	if !strings.Contains(html, "1 部无法预览") || !strings.Contains(html, "movie/99") || !strings.Contains(html, `name="file_1_0"`) || strings.Count(html, ` checked`) != 1 {
		t.Fatal("partial preview lost order or source quality")
	}
	for _, args := range []url.Values{
		{"choice": {"alice:movie/11", "alice:movie/11"}},
		{"choice": make([]string, batchLimit+1)},
		{"choice": {"alice:movie/11", "alice:movie/81"}, "previous": {"one"}},
	} {
		if strings.Contains(post("/preview", args).Body.String(), `id="receive"`) {
			t.Fatal("invalid batch accepted")
		}
	}
	one, err := b.plan(t.Context(), "movie/11", "alice")
	if err != nil {
		t.Fatal(err)
	}
	two, err := b.plan(t.Context(), "movie/81", "alice")
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range []Preview{one, two} {
		j := Job{Key: fmt.Sprint(i), State: "待核对", Works: []Work{{ID: v.ID, Peer: v.Peer, Label: v.Default, Dir: v.Dirs[v.Default], Files: []TaskFile{{Video: v.Files[0], State: "未确认"}}}}}
		if err := b.tasks.update(j); err != nil {
			t.Fatal(err)
		}
	}
	ids := url.Values{"id": {one.ID, two.ID}, "peer": {"alice", "alice"}, "previous": {"0", "1"}}
	if html := post("/preview", ids).Body.String(); strings.Count(html, `name="previous"`) != 2 || strings.Count(html, `data-size=`) != 2 {
		t.Fatal("cross-job retry failed")
	}
	ids["digest"] = []string{one.Digest, "stale"}
	ids["target"] = []string{one.Default, two.Default}
	ids.Set("file_0_0", "on")
	ids.Set("file_1_0", "on")
	// Inspect the queue before a worker consumes it.
	b.tasks.working = true
	if !strings.Contains(post("/receive", ids).Body.String(), "重新预览") || len(b.tasks.queue) > 0 {
		t.Fatal("partial enqueue after stale digest")
	}
	ids["digest"][1] = two.Digest
	ids.Del("file_0_0")
	ids.Set("omit_0", "1")
	ids.Set("omit_1", "1")
	if w := post("/receive", ids); len(b.tasks.queue) > 0 || !strings.Contains(w.Body.String(), "至少选择") {
		t.Fatal("empty batch")
	}
	ids.Del("omit_1")
	ids["target"][0] = ""
	if w := post("/receive", ids); len(b.tasks.queue) != 1 || !strings.HasPrefix(w.Header().Get("HX-Redirect"), "/tasks#job-") {
		t.Fatal("explicit omission", w.Body.String())
	}
	works := b.tasks.queue[0].Works
	if len(works) != 1 || works[0].ID != two.ID || works[0].Files[0].Video != two.Files[0] {
		t.Fatal("file index drift")
	}
}

func TestCompactJobs(t *testing.T) {
	a := meshTest(t)
	for i := 1; i <= 12; i++ {
		state := "已入库"
		if i == 11 {
			state = "待核对"
		}
		j := Job{Key: fmt.Sprint(i), State: state, Created: time.Unix(int64(i), 0), Works: []Work{{ID: "movie/11", Name: fmt.Sprintf("测试作品%d", i), Files: []TaskFile{{Video: file}}}}}
		if err := a.n.tasks.update(j); err != nil {
			t.Fatal(err)
		}
	}
	get := func(q string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		a.n.jobPage(w, httptest.NewRequest("GET", "/tasks?"+q, nil))
		return w
	}
	if html := get("").Body.String(); strings.Count(html, `class="job"`) != 10 || strings.Contains(html, file.Name) || !strings.Contains(html, "下一页") {
		t.Fatal("first page is not compact")
	}
	if html := get("state=review").Body.String(); strings.Count(html, `class="job"`) != 1 || !strings.Contains(html, "测试作品11") {
		t.Fatal("category filter")
	}
	if html := get("page=100").Body.String(); strings.Count(html, `class="job"`) != 2 || !strings.Contains(html, "上一页") {
		t.Fatal("page clamp")
	}
	if html := get("files=11&work=0").Body.String(); !strings.Contains(html, file.Name) || strings.Contains(html, `class="job"`) {
		t.Fatal("file fragment")
	}
	if get("files=11&work=-1").Code != 404 || get("partial=1&revision=12").Code != 204 {
		t.Fatal("invalid detail or unchanged revision")
	}
}
