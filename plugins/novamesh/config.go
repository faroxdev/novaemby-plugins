package main

import (
	"crypto/subtle"
	"errors"
	"net/netip"
	"net/url"
	"path"
	"regexp"
	"strings"
)

type Endpoint struct {
	URL   string
	token string
}
type Peer struct {
	Endpoint
	grant string
}
type Config struct {
	hostID            string
	prefs             Profile
	Name, PublicURL   string
	dataDir, pairFile string
	CD2Read, CD2Write Endpoint
	Destinations      map[string]string
	Peers             map[string]*Peer
}

var hostObjectID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
var validID = regexp.MustCompile(`^(movie|tv)/[1-9][0-9]{0,11}$`)
var slug = regexp.MustCompile(`^[A-Za-z0-9_-]{1,40}$`)

func secureEqual(a, b string) bool {
	return a != "" && subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}
func cleanDir(p string) bool {
	return strings.HasPrefix(p, "/") && path.Clean(p) == p && strings.Count(p, "/") >= 2 && !strings.ContainsAny(p, "\\\r\n\x00")
}
func (ep *Endpoint) validateURL() error {
	u, e := url.Parse(ep.URL)
	if e != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(ep.URL, "#") {
		return errors.New("服务地址无效")
	}
	ip, _ := netip.ParseAddr(u.Hostname())
	if u.Scheme != "https" && !(u.Scheme == "http" && (ip.IsLoopback() || u.Hostname() == "localhost" || ip.IsPrivate())) {
		return errors.New("远端节点需要 HTTPS 或本机隧道")
	}
	ep.URL = strings.TrimSuffix(ep.URL, "/")
	return nil
}
