package speculative

import (
	"regexp"
	"strings"
)

// IntentClassifier is local and conservative. Ambiguous drafts only hydrate
// context. No model or computer service sees the text during classification.
type IntentClassifier struct{}

var action = regexp.MustCompile(`\b(open|browse|navigate|launch|run|build|compile|debug|fix|edit|patch|test|implement|refactor|install|inspect|write|create|read|search|find|update|deploy|list|clone|execute|review|check)\b|打开|运行|构建|编译|修复|调试|编辑|修改|重构|安装|检查|查看|查找|搜索|写入|写个|编写|创建|新建|读取|测试|执行|浏览|实现|部署|访问`)
var target = regexp.MustCompile(`\b(workspace|repository|repo|project|file|folder|directory|browser|website|url|page|tabs?|terminal|shell|command|code|script|tests?|application|python|javascript|typescript|golang|sql|npm|git|docker|localhost)\b|https?://|[[:alnum:]_-]+\.(go|py|rs|java|tsx?|jsx?|json|ya?ml|md|css|html|sh|txt|csv|pdf)\b|工作区|项目|仓库|文件|目录|浏览器|网站|网页|链接|终端|命令|代码|脚本|程序|服务|单测|测试用例|页面|表格|文档`)
var command = regexp.MustCompile(`^(go (test|build|run)|npm (run|test|install)|git (status|diff|clone)|pytest|make (test|build))([[:space:]]|$)`)

func (IntentClassifier) Actionable(draft string) bool {
	text := strings.ToLower(strings.TrimSpace(draft))
	if command.MatchString(text) {
		return true
	}
	// One ambiguous word (for example "test") cannot supply both signals.
	verb := action.FindStringIndex(text)
	return verb != nil && (target.MatchString(text[:verb[0]]) || target.MatchString(text[verb[1]:]))
}
