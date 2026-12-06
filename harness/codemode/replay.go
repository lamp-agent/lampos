package codemode

import (
	"crypto/sha256"
	"math/rand/v2"
	"time"

	"github.com/dop251/goja"
)

type replaySources struct {
	seed  string
	clock time.Time
}

func (s *replaySources) install(vm *goja.Runtime) error {
	rng := rand.New(rand.NewChaCha8(sha256.Sum256([]byte(s.seed))))
	vm.SetRandSource(rng.Float64)
	now := s.clock.UTC()
	vm.SetTimeSource(func() time.Time { return now })
	_, err := vm.RunProgram(utcDates)
	return err
}

// Goja uses time.Local for calendar methods even with SetTimeSource. Keep
// calendar operations in UTC for this realm only. Unzoned ISO inputs use UTC.
// Non-ISO strings require an explicit time zone, as they otherwise depend on
// the host's local calendar. Date.now and Math.random are native VM sources,
// shared by all code compiled in the realm, including eval.
var utcDates = goja.MustCompile("replay-date.js", `(function (Native) {
	const proto = Native.prototype;
	const construct = Reflect.construct;
	const uncurry = fn => Function.prototype.call.bind(fn);
	const getTime = uncurry(proto.getTime);
	const asString = String;
	const trim = uncurry(String.prototype.trim);
	const exec = uncurry(RegExp.prototype.exec);
	const parseNative = Native.parse;
	const toUTCString = proto.toUTCString;
	const toISOString = proto.toISOString;
	const dateOnly = /^([+-]\d{6}|\d{4})(-\d\d(-\d\d)?)?$/;
	const localISO = /^((?:[+-]\d{6}|\d{4})-\d\d-\d\d)[Tt ](\d\d:\d\d(:\d\d(\.\d+)?)?)$/;
	const withZone = /(Z|[+-]\d\d:?\d\d|\b(?:GMT|UTC))$/i;

	function parse(value) {
		const input = trim(asString(value));
		const match = exec(localISO, input);
		if (match !== null) return parseNative(match[1] + "T" + match[2] + "Z");
		if (exec(dateOnly, input) !== null || exec(withZone, input) !== null) return parseNative(input);
		return NaN;
	}
	function Date(...args) {
		if (!new.target) return toUTCString.call(new Native());
		let value;
		if (args.length === 0) value = Native.now();
		else if (args.length > 1) value = Native.UTC(...args);
		else if (typeof args[0] === "string") value = parse(args[0]);
		else if (args[0] instanceof Native) value = getTime(args[0]);
		else value = +args[0];
		return construct(Native, [value], new.target);
	}
	Date.prototype = proto;
	proto.constructor = Date;
	Object.defineProperties(Date, {
		now: {value: Native.now, configurable: true, writable: true},
		UTC: {value: Native.UTC, configurable: true, writable: true},
		parse: {value: parse, configurable: true, writable: true}
	});
	for (const part of ["FullYear", "Month", "Date", "Day", "Hours", "Minutes", "Seconds", "Milliseconds"]) {
		proto["get"+part] = proto["getUTC"+part];
		if (part !== "Day") proto["set"+part] = proto["setUTC"+part];
	}
	proto.getTimezoneOffset = function () { return isNaN(getTime(this)) ? NaN : 0; };
	proto.toString = proto.toLocaleString = toUTCString;
	proto.toDateString = proto.toLocaleDateString = function () {
		if (isNaN(getTime(this))) return "Invalid Date";
		return toISOString.call(this).split("T")[0];
	};
	proto.toTimeString = proto.toLocaleTimeString = function () {
		if (isNaN(getTime(this))) return "Invalid Date";
		return toISOString.call(this).split("T")[1];
	};
	globalThis.Date = Date;
})(Date)`, true)

// Keep the public diagnostic safe while allowing the durable driver to
// distinguish pending work, a stale lease, or an incomplete database write.
type replayToolError struct{ cause error }

func (e replayToolError) Error() string        { return ErrTool.Error() }
func (e replayToolError) Unwrap() error        { return e.cause }
func (e replayToolError) Is(target error) bool { return target == ErrTool }
