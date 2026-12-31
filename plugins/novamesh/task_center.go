package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

type taskStats struct {
	Works, Files, Verified, Attempted int
	Bytes                             int64
	Issues                            map[string]int
}

func (s *taskStats) add(w Work, reason string) {
	s.Works++
	for _, file := range w.Files {
		s.Files++
		if file.State == "已核验" {
			s.Verified++
			s.Bytes += file.Size
		}
		if file.State == "已核验" || file.State == "未确认" {
			s.Attempted++
		}
	}
	if reason != "" {
		if s.Issues == nil {
			s.Issues = map[string]int{}
		}
		s.Issues[reason]++
	}
}
func (s taskStats) Rate() string {
	if s.Attempted == 0 {
		return "—"
	}
	return fmt.Sprintf("%.1f%%", 100*float64(s.Verified)/float64(s.Attempted))
}

// Only fixed labels may be exported. Do not include raw messages, IDs, search
// text, paths, titles, destinations, peer names, or hashes in this report.
func failureClass(w Work, category, msg string) string {
	if category == "held" {
		return "编号待定"
	}
	if category != "review" {
		return ""
	}
	reason := cmp.Or(w.Problem, msg)
	for _, group := range []struct {
		name  string
		terms []string
	}{
		{"限流", []string{"429", "限流", "繁忙"}},
		{"超时", []string{"超时", "deadline"}},
		{"取消或重启", []string{"取消", "重启", "服务关闭"}},
		{"目标重名", []string{"同名", "目标文件名"}},
		{"校验", []string{"校验", "SHA1", "未核实"}},
		{"版本或数量", []string{"画质", "大小限制", "1500"}},
		{"连接", []string{"网络", "连接", "域名", "TLS"}},
		{"来源或授权", []string{"授权", "清单", "来源", "片单", "目录"}},
		{"CD2 写入", []string{"CD2", "上传"}},
	} {
		for _, term := range group.terms {
			if strings.Contains(reason, term) {
				return group.name
			}
		}
	}
	return "其他待核对"
}

type jobBlock struct {
	ID      string
	Created time.Time
	Rows    []taskRow
	Stats   taskStats
}
type taskView struct {
	Shell
	Paused                                         bool
	Groups                                         []submission
	Counts                                         map[string]int
	Pending                                        map[string]bool
	Revision, State, Warning, Query, Reason, Batch string
	Blocks                                         []jobBlock
	Grouped                                        bool
	Page, Pages, Prev, Next                        int
	Stats                                          taskStats
	Reasons                                        map[string]int
}

func (v *taskView) build(jobs []Job, r *http.Request) {
	q := r.URL.Query()
	v.Query = strings.TrimSpace(q.Get("q"))
	v.Reason = q.Get("reason")
	v.Batch = q.Get("batch")
	v.Grouped = q.Get("group") == "1" && v.Batch == ""
	v.Counts = map[string]int{}
	v.Pending = map[string]bool{}
	v.Reasons = map[string]int{}
	term := strings.ToLower(v.Query)
	var rows []taskRow
	var batches []jobBlock
	positions := map[string]int{}
	for _, j := range jobs {
		id := cmp.Or(j.Submission, j.Key)
		for i := range j.Works {
			work := &j.Works[i]
			if work.pending(j) {
				v.Pending[work.ID] = true
			}
			if v.Batch != "" && id != v.Batch || term != "" && !strings.Contains(strings.ToLower(work.Name+" "+work.ID+" "+work.Peer), term) {
				continue
			}
			status := work.Status(j.State)
			cat := taskCategory(status, j.Active())
			fallback := j.Message
			if len(j.Works) > 1 && strings.HasPrefix(fallback, "《") {
				fallback = "批次已停止，请核对本条进度"
			}
			reason := failureClass(*work, cat, fallback)
			if reason != "" {
				v.Reasons[reason]++
			}
			if v.Reason != "" && reason != v.Reason {
				continue
			}
			v.Counts[cat]++
			v.Counts[""]++
			if v.State != "" && cat != v.State {
				continue
			}
			if v.Paused && cat == "active" && status != "尝试秒传" && status != "核验中" {
				status = "已暂停"
			}
			msg := work.Problem
			if msg == "" && len(work.Held) > 0 {
				msg = fmt.Sprintf("%d 个文件的编号无法确认，已留待核对", len(work.Held))
			}
			if msg == "" && cat == "review" {
				msg = fallback
			}
			if reason != "" {
				msg = reason + " · " + msg
			}
			v.Stats.add(*work, reason)
			row := taskRow{Work: work, Key: j.Key, Index: i, Count: len(j.Works), Created: j.Created, LabelState: status, Reason: msg, Active: j.Active(), Retry: j.CanRetry() && work.Remaining()}
			if !v.Grouped {
				rows = append(rows, row)
				continue
			}
			k, ok := positions[id]
			if !ok {
				k = len(batches)
				positions[id] = k
				batches = append(batches, jobBlock{ID: id, Created: j.Created})
			}
			block := &batches[k]
			block.Stats.add(*work, reason)
			if len(block.Rows) < 10 {
				block.Rows = append(block.Rows, row)
			}
		}
	}
	count := len(rows)
	if v.Grouped {
		count = len(batches)
	}
	const perPage = 10
	v.Pages = max(1, (count+perPage-1)/perPage)
	v.Page = max(1, min(v.Page, v.Pages))
	v.Prev, v.Next = v.Page-1, v.Page+1
	start, end := (v.Page-1)*perPage, min(v.Page*perPage, count)
	if v.Grouped {
		v.Blocks = batches[start:end]
	} else if count > 0 {
		v.Blocks = []jobBlock{{Rows: rows[start:end]}}
	}
}

// Purge only completed rows, keeping mixed batches, unconfirmed files and
// outstanding receipts. No operation here touches the receiving drive.
func (s *taskStore) clearDone(rev string) string {
	if rev != fmt.Sprint(s.revision) {
		return "任务已变化，请核对后重试"
	}
	changed := map[string]Job{}
	count := 0
	for key, j := range s.list {
		if j.Active() || s.current == key {
			continue
		}
		kept := slices.DeleteFunc(slices.Clone(j.Works), func(w Work) bool { return taskCategory(w.Status(j.State), false) == "done" })
		if len(kept) < len(j.Works) {
			count += len(j.Works) - len(kept)
			j.Works = kept
			changed[key] = j
		}
	}
	const fail = "清理失败，已保留原记录"
	if count == 0 {
		return "没有可清理的已完成记录"
	}
	if s.db != nil {
		tx, err := s.db.Begin()
		if err != nil {
			return fail
		}
		defer tx.Rollback()
		for id, j := range changed {
			if len(j.Works) == 0 {
				_, err = tx.Exec("DELETE FROM tasks WHERE id=?", id)
			} else {
				raw, e := json.Marshal(j)
				if e != nil {
					return fail
				}
				_, err = tx.Exec("INSERT OR REPLACE INTO tasks(id,body) VALUES(?,?)", id, raw)
			}
			if err != nil {
				return fail
			}
		}
		if tx.Commit() != nil {
			return fail
		}
	}
	for id, j := range changed {
		if len(j.Works) == 0 {
			delete(s.list, id)
		} else {
			s.list[id] = j
		}
	}
	s.revision++
	return fmt.Sprintf("已清理 %d 条已完成记录，CD2 文件保留。", count)
}
