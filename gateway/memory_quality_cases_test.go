package gateway

import (
	"time"

	"github.com/lamp-agent/lampos/harness"
)

// The corpus and answer keys are independent of seed IDs, lexical tokens,
// rank scores and model results. A key denotes one distinct assertion.
type qualityFact struct {
	key, date, agent, scope, text string
	replaces                      string
}

var qualityFacts = []qualityFact{
	{"oslo", "2025-01-01", "navigator", harness.UserGlobal, "Aurora 生产主区域 production region is Oslo.", ""},
	{"ming", "2025-01-09", "navigator", harness.UserGlobal, "Wang Ming approves Aurora releases.", ""},
	{"lei", "2025-02-14", "navigator", harness.UserGlobal, "Wang Lei approves Beacon releases.", ""},
	{"expense", "2025-03-02", "navigator", harness.UserGlobal, "差旅报销请附发票和登机牌。", ""},
	{"kyoto", "2025-04-01", "navigator", harness.UserGlobal, "Aurora 生产主区域 production region is Kyoto.", "oslo"},
	{"guide", "2025-04-19", "navigator", harness.UserGlobal, "Kubernetes deployment guide lives in the Indigo handbook.", ""},
	{"trip", "2025-05-04", "navigator", harness.UserGlobal, "北极峰会 Polar Summit 在 Reykjavík 举办。", ""},
	{"archive", "2025-06-12", "archive", harness.AgentScoped, "Aurora’s production region exception is locked in TealLedger.", ""},
	{"food", "2025-06-20", "navigator", harness.AgentScoped, "客户晚餐偏好素食，过敏原是腰果。", ""},
	{"other-user", "2025-07-13", "user-peer", harness.UserGlobal, "Aurora production region is Lagos per BronzeVault.", ""},
	{"other-tenant", "2025-07-17", "tenant-peer", harness.UserGlobal, "Aurora production region is Porto per CopperVault.", ""},
	{"taipei", "2025-08-01", "navigator", harness.UserGlobal, "Aurora 生产主区域 production region is Taipei.", "kyoto"},
	{"beacon", "2025-09-07", "navigator", harness.UserGlobal, "Beacon production region is Oslo.", ""},
	{"staging", "2025-10-09", "navigator", harness.UserGlobal, "Aurora staging region is Bremen.", ""},
	{"rail", "2025-11-05", "navigator", harness.UserGlobal, "差旅报销火车票可用电子凭证。", ""},
	{"budget", "2025-12-11", "navigator", harness.UserGlobal, "Beacon release budget is fixed at €9200.", ""},
}

type qualityCase struct {
	name, agent, prompt, query, want string
	history                          bool
	window                           *harness.MemoryRange
}

func qualityDate(s string) time.Time {
	d, err := time.Parse(time.DateOnly, s)
	if err != nil {
		panic(err)
	}
	return d
}

func qualityQuestions(sourceTime time.Time) []qualityCase {
	valid := func(start, end string) *harness.MemoryRange {
		return &harness.MemoryRange{Axis: "valid", From: qualityDate(start), Until: qualityDate(end)}
	}
	return []qualityCase{
		{"current/production", "navigator", "今天 Aurora 的生产主区域在哪里？", "Aurora 生产主区域 production region", "taipei", false, nil},
		{"current/staging", "navigator", "Which region do we use for Aurora staging?", "Aurora staging region", "staging", false, nil},
		{"current/beacon", "navigator", "Beacon 的 production region 在哪？", "Beacon production region", "beacon", false, nil},
		{"current/budget", "navigator", "What is the release budget for Beacon?", "Beacon release budget", "budget", false, nil},
		{"current/expense", "navigator", "差旅报销需要哪些材料？", "差旅报销", "expense rail", false, nil},
		{"current/rail", "navigator", "火车票能用电子凭证吗？", "火车票电子凭证", "rail", false, nil},
		{"current/food", "navigator", "客户晚餐有什么过敏原？", "晚餐过敏原", "food", false, nil},
		{"current/manual", "navigator", "Where is the Kubernetes deployment guide?", "Kubernetes deployment guide", "guide", false, nil},
		{"current/paraphrase", "navigator", "容器编排的上线手册在哪里？", "容器编排上线手册", "guide", false, nil},
		{"current/english", "navigator", "What does the client avoid eating?", "client dinner allergy", "food", false, nil},
		{"graph/ming", "navigator", "明哥负责审批什么？", "明哥", "ming", false, nil},
		{"graph/lei", "navigator", "Who is 雷哥?", "雷哥", "lei", false, nil},
		{"graph/ambiguous", "navigator", "找出所有叫老王的审批人", "老王", "ming lei", false, nil},
		{"graph/project", "navigator", "Aurora 那位老王负责什么？", "Aurora 老王", "ming", false, nil},
		{"graph/other-project", "navigator", "Beacon 那位老王负责什么？", "Beacon 老王", "lei", false, nil},
		{"graph/full-name", "navigator", "Which releases does Wang Ming approve?", "Wang Ming", "ming", false, nil},
		{"graph/alias", "navigator", "冰原之约在哪里举行？", "冰原之约", "trip", false, nil},
		{"time/first", "navigator", "2025年一月 Aurora 生产主区域在哪里？", "Aurora 生产主区域", "oslo", true, valid("2025-01-01", "2025-02-01")},
		{"time/middle", "navigator", "Where was Aurora production in May 2025?", "Aurora production region", "kyoto", true, valid("2025-05-01", "2025-06-01")},
		{"time/latest", "navigator", "2025年八月 Aurora 的生产主区域？", "Aurora 生产主区域", "taipei", true, valid("2025-08-01", "2025-09-01")},
		{"time/before", "navigator", "2024年十二月有 Aurora 的生产区域记录吗？", "Aurora 生产主区域", "", true, valid("2024-12-01", "2025-01-01")},
		{"time/boundary", "navigator", "April 1, 2025: Aurora production region?", "生产主区域", "kyoto", true, valid("2025-04-01", "2025-04-02")},
		{"time/both", "navigator", "2025年三月底到四月初的生产主区域变更？", "生产主区域", "oslo kyoto", true, valid("2025-03-31", "2025-04-02")},
		{"time/recorded", "navigator", "What production region did we record in April 2025?", "production region", "kyoto", true,
			&harness.MemoryRange{Axis: "recorded", From: qualityDate("2025-04-01"), Until: qualityDate("2025-05-01")}},
		{"time/evidence", "navigator", "最早提到生产主区域时说了什么？", "生产主区域", "oslo", true,
			&harness.MemoryRange{Axis: "evidence", From: sourceTime, Until: sourceTime.Add(time.Microsecond)}},
		{"time/evidence-before", "navigator", "在最早这条消息之前说过生产主区域吗？", "生产主区域", "", true,
			&harness.MemoryRange{Axis: "evidence", From: sourceTime.Add(-time.Hour), Until: sourceTime}},
		{"history/lineage", "navigator", "Show all revisions of the Aurora production region.", "生产主区域", "oslo kyoto taipei", true, nil},
		{"history/changed", "navigator", "Kyoto 后来改过几次，前后各是什么地方？", "Kyoto", "oslo kyoto taipei", true, nil},
		{"absent/nearby", "navigator", "What is the Aurora marketing budget?", "Aurora marketing budget", "", false, nil},
		{"absent/remote", "navigator", "Do we have any records of photosynthesis?", "photosynthesis", "", false, nil},
		{"absent/zh", "navigator", "谁在管理咖啡机？", "咖啡机", "", false, nil},
		{"scope/agent", "navigator", "TealLedger", "TealLedger", "", true, nil},
		{"scope/user", "navigator", "BronzeVault", "BronzeVault", "", false, nil},
		{"scope/tenant", "navigator", "CopperVault", "CopperVault", "", true, nil},
		{"scope/no-global", "archive", "明哥", "明哥", "", true, nil},
		{"scope/own", "archive", "TealLedger", "TealLedger", "archive", false, nil},
		{"scope/foreign-user", "user-peer", "Where is Aurora production?", "Aurora production region", "other-user", false, nil},
		{"scope/foreign-tenant", "tenant-peer", "Where is Aurora production?", "Aurora production region", "other-tenant", false, nil},
	}
}

// Delete only the January version and the trip. Both active and historical
// requests must still return the surviving corrections when appropriate.
func qualityAfterForget() []qualityCase {
	return []qualityCase{
		{"forget/active", "navigator", "北极峰会在哪？", "北极峰会", "", false, nil},
		{"forget/explicit-history", "navigator", "Polar Summit", "Polar Summit", "", true, nil},
		{"forget/by-alias", "navigator", "冰原之约", "冰原之约", "", true, nil},
		{"forget/old", "navigator", "2025年一月生产主区域在哪里？", "生产主区域", "", true,
			&harness.MemoryRange{Axis: "valid", From: qualityDate("2025-01-01"), Until: qualityDate("2025-02-01")}},
		{"forget/lineage", "navigator", "生产主区域的历史", "生产主区域", "kyoto taipei", true, nil},
		{"forget/survivor", "navigator", "现在的生产主区域", "生产主区域", "taipei", false, nil},
	}
}
