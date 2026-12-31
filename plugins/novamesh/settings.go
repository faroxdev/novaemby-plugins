package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

func atomicJSON(file string, store any) error {
	dir := filepath.Dir(file)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".connections-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(f).Encode(store); err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err != nil {
		return err
	} else if e != nil {
		return e
	}
	return os.Rename(f.Name(), file)
}
func (n *node) setDrives() {
	n.source = nil
	n.receiver = nil
	if ep := n.cfg.CD2Read; ep.URL != "" {
		n.source = cd{ep, ""}
	}
	if ep := n.cfg.CD2Write; ep.URL != "" {
		n.receiver = cd{ep, "novamesh-" + n.cfg.Name}
	}
	n.receiverVersion = key()
}

type settingsView struct {
	Watch watchView
	Shell
	Selection, Message         string
	Profile                    Profile
	Success, HasRead, HasWrite bool
}

// This gate only wraps the hosted admin UI. Assets and authenticated
// server-to-server requests have their own routes and never render setup.
func (n *node) requireSetup(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.mu.RLock()
		ready := n.cfg.PublicURL != "" && n.cfg.prefs.Alias != ""
		alias := n.cfg.prefs.Alias
		if alias == n.cfg.Name {
			alias = ""
		}
		n.mu.RUnlock()
		if ready || r.Method == "POST" && r.URL.Path == "/settings/setup" {
			next.ServeHTTP(w, r)
			return
		}
		if r.Method == "GET" {
			switch r.URL.Path {
			case "/", "/settings", "/friends", "/tasks":
				render(w, "setup.html", Profile{Alias: alias})
				return
			}
		}
		http.Error(w, "请先设置主机名和本机外网地址", http.StatusConflict)
	})
}

func (n *node) finishSetup(alias, address string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cfg.PublicURL != "" {
		return errors.New("本机已完成设置，请刷新页面")
	}
	v := n.cfg.prefs
	if err := n.editIdentity(&v, alias, address); err != nil {
		return err
	}
	return n.cfg.saveProfile(v)
}

func (n *node) settings(w http.ResponseWriter, r *http.Request) {
	var v settingsView
	tmpl := "settings.html"
	if r.Method == "POST" {
		r.Body = http.MaxBytesReader(w, r.Body, 192<<10)
		if err := r.ParseForm(); err != nil {
			http.Error(w, "无法读取设置", http.StatusBadRequest)
			return
		}
		switch r.PathValue("service") {
		case "setup":
			if err := n.finishSetup(r.PostForm.Get("alias"), r.PostForm.Get("public")); err != nil {
				result(w, err.Error())
				return
			}
			w.Header().Set("HX-Redirect", "/settings#nova")
			render(w, "setupSaved", nil)
			return
		case "libraries":
			if err := n.selectLibraries(r.PostForm); err != nil {
				result(w, err.Error())
				return
			}
			tmpl = "libraryPicker"
		case "watch":
			n.watchAction(w, r)
			return
		case "versions":
			n.saveRule(w, r)
			return
		case "profile":
			section := r.PostForm.Get("section")
			if section != "identity" && section != "storage" {
				http.Error(w, "未知设置", http.StatusBadRequest)
				return
			}
			if err := n.profileSave(r); err != nil {
				w.Header().Set("HX-Retarget", "#"+section+"-result")
				w.Header().Set("HX-Reswap", "innerHTML")
				result(w, err.Error()+"。本次更改未保存。")
				return
			}
			tmpl = section + "Form"
			v.Message = "主机与同步设置已保存。"
			if section == "storage" {
				v.Message = "接收目录、分享目录和路径设置已保存。"
			}
		default:
			http.NotFound(w, r)
			return
		}
		v.Success = true
	}
	n.mu.RLock()
	v.Shell = n.shell("设置")
	v.Watch = n.watchView(r.URL.Query().Get("find"))
	v.Profile = n.cfg.prefs
	v.Profile.PublicURL = strings.TrimSuffix(v.Profile.PublicURL, meshPath)
	v.Selection = n.cfg.selectionKey()
	v.HasRead, v.HasWrite = n.source != nil, n.receiver != nil
	n.mu.RUnlock()
	render(w, tmpl, v)
}
