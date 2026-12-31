package main

// Keep the original ceiling for short clips: a larger grant must never
// permit reconstructing a complete file.
const (
	verifyPiece = 1 << 20
	verifyLimit = 4 << 20
	verifyReads = 5
	chainHeader = "NovaMesh-Verify-Chain"
)

// Only the sharing administrator can raise a pairing's allowance. A
// protocol capability header is never an authorization decision.
func (p Policy) VerificationMiB() int {
	if p.ExtendedVerification {
		return verifyLimit >> 20
	}
	return 1
}

func (q verifyRequest) budget() uint64 {
	if q.File.Size <= verifyLimit {
		return verifyPiece
	}
	return verifyLimit
}

type verifyRange struct{ Offset, Length uint64 }

// The sender keeps this in SQLite, never trusts a peer-supplied read history.
// The receiver independently checks the same constraints before each fetch.
type verifyChain struct {
	Binding string
	Reads   []verifyRange
}

func (c *verifyChain) accept(q verifyRequest) string {
	if len(c.Reads) >= verifyReads {
		return "每次秒传最多读取 5 段"
	}
	if (len(c.Reads) == 0) != (q.Ticket == "") {
		return "校验凭据缺失或已失效"
	}
	if reason := q.rangeProblem(); reason != "" {
		return reason
	}
	total := q.Length
	for _, r := range c.Reads {
		total += r.Length
		if q.Offset == r.Offset+r.Length {
			return "检测到连续顺序读取"
		}
		if q.Offset == r.Offset && q.Length == r.Length {
			return "重复请求同一校验片段"
		}
	}
	if total > q.budget() {
		return "超过文件校验额度"
	}
	c.Reads = append(c.Reads, verifyRange{q.Offset, q.Length})
	return ""
}
