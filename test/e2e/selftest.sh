#!/usr/bin/env bash
# Checks scenarios.sh itself, without the stand: a scenario that fails, or
# that dies of a shell error, must fail the run. The scenarios here are
# exported functions, which scenarios.sh inherits; it runs only the ones
# named, so nothing touches a cluster. Run by `make lint`.
set -euo pipefail

cd "$(dirname "$0")"

# shellcheck disable=SC2317,SC2329,SC2034 # called by scenarios.sh, through export -f; the variables are its
{
  scenario_selftest_ok() { wait_until 0 "true failed" true || return; echo "   ok"; }
  # What a GNU-only `date -d` did on macOS: the command substitution is
  # empty, the arithmetic expansion is a syntax error, and bash drops the
  # command it happens in.
  scenario_selftest_shell_error() { local t0=1; echo "   $(( t0 - $(false) ))s"; }
  # The two ways a scenario says it failed: a check, and a wait that ran out.
  scenario_selftest_fail() { false || fail "on purpose" || return; }
  scenario_selftest_timeout() { wait_until 0 "timed out on purpose" false || return; }
  # A scenario that changed the stand registers what undoes it: run when it
  # fails, dies of a shell error or is interrupted, not when it puts things
  # back itself.
  undone() { echo "   undone $*"; }
  scenario_selftest_undo_ok() { undo=(undone ok); undo=(); }
  scenario_selftest_undo_fail() { undo=(undone fail); false || fail "on purpose" || return; }
  scenario_selftest_undo_shell_error() { local t0=1; undo=(undone shell-error); echo "   $(( t0 - $(false) ))s"; }
  scenario_selftest_undo_int() { undo=(undone int); kill -INT $$; sleep 5; }
  scenario_selftest_undo_term() { undo=(undone term); kill -TERM $$; sleep 5; }
  # The wait of scaler_service off tells a failed iptables from a rule that
  # is not there. docker and kubectl stand in for the cluster.
  kubectl() { echo "kubectl ${*: -4}"; }
  report() { local ipt_rc ipt_out ipt_err; ! no_endpoint k3s-a || return; endpoint_report k3s-a; }
  scenario_selftest_iptables_fails() {
    docker() { echo "service is not running" >&2; return 3; }
    report
  }
  scenario_selftest_iptables_silent() {
    docker() { :; }
    report
  }
  scenario_selftest_rule_missing() {
    docker() { printf '%s\n' "-P INPUT ACCEPT" "-A KUBE-SVC -m comment --comment \"kfklease/kfklease:http\" -j ACCEPT"; }
    report
  }
  scenario_selftest_rule_there() {
    docker() { echo "-A KUBE-SERVICES -m comment --comment \"kfklease/kfklease:grpc has no endpoints\" -j REJECT"; }
    local ipt_rc ipt_out ipt_err
    no_endpoint k3s-a || fail "rule not found" || return
  }
}
export -f scenario_selftest_ok scenario_selftest_shell_error scenario_selftest_fail scenario_selftest_timeout \
  undone scenario_selftest_undo_ok scenario_selftest_undo_fail scenario_selftest_undo_shell_error \
  scenario_selftest_undo_int scenario_selftest_undo_term \
  kubectl report scenario_selftest_iptables_fails scenario_selftest_iptables_silent \
  scenario_selftest_rule_missing scenario_selftest_rule_there

failed=0

# expect <want exit: 0 or nonzero> <scenarios...>
expect() {
  expect_says "$1" "" "${@:2}"
}

# expect_says <want exit> <pattern> <scenarios...> is expect, and the output
# must match the glob <pattern>; with a leading !, must not.
expect_says() {
  local want=$1 pattern=$2 out rc=0 says=true
  shift 2
  out=$(./scenarios.sh "$@" 2>&1) || rc=$?
  if [[ $pattern == !* ]]; then
    # shellcheck disable=SC2053 # a glob, on purpose
    [[ $out != ${pattern#!} ]] || says=false
  elif [[ -n $pattern ]]; then
    # shellcheck disable=SC2053
    [[ $out == $pattern ]] || says=false
  fi
  if $says && { [[ $want == 0 && $rc == 0 && $out == *"all scenarios passed"* ]] \
      || [[ $want != 0 && $rc != 0 && $out != *"all scenarios passed"* ]]; }; then
    echo "ok: scenarios.sh $* exits ${rc}${pattern:+, output ${pattern}}"
  else
    echo "FAILED: scenarios.sh $* exits ${rc}, want ${want}${pattern:+, output ${pattern}}:" >&2
    echo "$out" >&2
    failed=1
  fi
}

expect 0 selftest-ok selftest-ok
expect nonzero selftest-ok selftest-shell-error selftest-ok
expect nonzero selftest-shell-error
expect nonzero selftest-ok selftest-fail selftest-ok
expect nonzero selftest-ok selftest-timeout selftest-ok
expect nonzero no-such-scenario
expect_says 0 '!*undone*' selftest-undo-ok selftest-ok
expect_says nonzero '*undone fail*' selftest-ok selftest-undo-fail selftest-ok
expect_says nonzero '*undone shell-error*' selftest-undo-shell-error
expect_says nonzero '*did not finish (exit 130)*undone int*' selftest-undo-int selftest-ok
expect_says nonzero '*did not finish (exit 143)*undone term*' selftest-undo-term selftest-ok
expect_says 0 '*exit 3, stderr: service is not running*the command FAILED*' selftest-iptables-fails
expect_says 0 '*exit 0, stderr: (empty)*printed nothing*' selftest-iptables-silent
expect_says 0 '*printed 2 rules, none says*kfklease/kfklease:http*' selftest-rule-missing
expect_says 0 '*selector of service kfklease: kubectl*EndpointSlices:*kubectl*' selftest-rule-missing
expect 0 selftest-rule-there
exit "$failed"
