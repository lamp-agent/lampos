package evolved

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/mutator"
)

// Each fixture invokes a new existing isolated verifier process. The deployment
// supplies neither a host workspace nor a user-selected Python path or command.
func transformVerifier(cas bundleStore) func(context.Context, arena.ExecutionTarget) error {
	return func(parent context.Context, t arena.ExecutionTarget) error {
		ctx, cancel := context.WithTimeout(parent, 12*time.Second)
		defer cancel()
		expected, ok := mutator.ReviewedTransform(t.Transform)
		if !ok || !skillbundle.ValidName(t.Name) || !skillbundle.ValidDigest(t.Digest) {
			return errors.New("invalid transform target")
		}
		object, err := cas.OpenBundle(ctx, t.Digest)
		if err != nil {
			return err
		}
		var source []byte
		name, err := skillbundle.ReadManifest(ctx, t.Digest, object, func(path string, size int64, file io.Reader) error {
			if path != "scripts/transform.py" {
				_, err := io.Copy(io.Discard, file)
				return err
			}
			if size != int64(len(expected)) || source != nil {
				return errors.New("invalid transform entry")
			}
			var readErr error
			source, readErr = io.ReadAll(file)
			return readErr
		})
		if err = errors.Join(err, object.Close()); err != nil {
			return err
		}
		if name != t.Name || string(source) != expected {
			return errors.New("transform content mismatch")
		}
		var fixtures [arena.TransformCaseCount][2]string
		switch t.Transform {
		case "unique_strings":
			fixtures = [...][2]string{{"[]", "[]"}, {`["b","a","b","a"]`, `["b","a"]`}, {`["","猫","Cat","cat","猫"]`, `["","猫","Cat","cat"]`}}
		case "trim_lines":
			fixtures = [...][2]string{{`"\n\t\r\n"`, "[]"}, {`" a \r\n a \n b "`, `["a","a","b"]`}, {`"  你好 \n\tkeep space  "`, `["你好","keep space"]`}}
		default:
			return errors.New("missing independent transform fixtures")
		}
		for _, pair := range fixtures {
			if err = verifySkillCase(ctx, string(source), mutator.SkillTestCase{Input: []byte(pair[0]), ExpectedOutput: []byte(pair[1])}); err != nil {
				return err
			}
		}
		return nil
	}
}
