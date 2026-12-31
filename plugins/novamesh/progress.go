package main

import (
	"errors"
	"slices"
	"time"
)

// A new snapshot and the retirement of its deltas are a single SQLite
// statement, including multi-job submissions and deletion of a work.
const progressSchema = `
 PRAGMA journal_mode=WAL;
 CREATE TABLE IF NOT EXISTS file_progress (
   job TEXT NOT NULL, work INTEGER NOT NULL, pos INTEGER NOT NULL,
   state TEXT NOT NULL, checked INTEGER NOT NULL,
   PRIMARY KEY(job,work,pos)
 ) WITHOUT ROWID;
 CREATE TRIGGER IF NOT EXISTS reset_file_progress AFTER INSERT ON tasks
 BEGIN DELETE FROM file_progress WHERE job=new.id; END;
 CREATE TRIGGER IF NOT EXISTS delete_file_progress AFTER DELETE ON tasks
 BEGIN DELETE FROM file_progress WHERE job=old.id; END;
`

func cloneJob(j Job) Job {
	j.Works = slices.Clone(j.Works)
	for i, w := range j.Works {
		j.Works[i].Files = slices.Clone(w.Files)
		j.Works[i].Held = slices.Clone(w.Held)
	}
	return j
}
func (s *taskStore) restoreProgress() error {
	rows, err := s.db.Query("SELECT job,work,pos,state,checked FROM file_progress")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, state string
		var i, k int
		var checked int64
		if err = rows.Scan(&id, &i, &k, &state, &checked); err != nil {
			return err
		}
		j := s.list[id]
		if i < 0 || i >= len(j.Works) || k < 0 || k >= len(j.Works[i].Files) || !j.Active() {
			return errors.New("文件进度与批次不匹配")
		}
		f := &j.Works[i].Files[k]
		switch state {
		case "已核验":
			f.Checked = time.Unix(0, checked)
		case "尝试秒传", "核验中":
		default:
			return errors.New("未知的文件进度")
		}
		f.State = state
	}
	return rows.Err()
}
func (s *taskStore) fileProgress(j *Job, w *Work, k int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := s.list[j.Key]
	idx := slices.IndexFunc(snap.Works, func(x Work) bool { return x.ID == w.ID })
	if idx < 0 || k < 0 || k >= len(snap.Works[idx].Files) || snap.Works[idx].Files[k].Video != w.Files[k].Video {
		return errors.New("文件清单已变化，停止写入")
	}
	f := w.Files[k]
	if s.db != nil {
		_, err := s.db.Exec("INSERT OR REPLACE INTO file_progress(job,work,pos,state,checked) VALUES(?,?,?,?,?)", j.Key, idx, k, f.State, f.Checked.UnixNano())
		if err != nil {
			return errors.New("无法保存文件进度，请检查 CD2 与插件存储空间")
		}
	}
	snap.Works = slices.Clone(snap.Works)
	snap.Works[idx].Files = slices.Clone(snap.Works[idx].Files)
	snap.Works[idx].Files[k] = f
	snap.Updated = time.Now()
	s.list[j.Key] = snap
	s.revision++
	return nil
}
