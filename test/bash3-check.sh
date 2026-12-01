#!/usr/bin/env bash
# Fails if a script under test/ uses a builtin, an expansion or an operator
# that bash 3.2 does not have: the /bin/bash of macOS, where the stand runs
# too. Run by `make lint`.
#
# This is a search for known constructs, not a run under bash 3.2: what is
# not in the list below gets through, and so does anything in a comment
# (lines that begin with #) or on the line of a trailing comment that hides
# it. Each construct is checked against an example first, so a pattern that
# no longer matches what it is meant to fails here instead of passing
# everything. This file is not searched: its examples are the constructs.
set -euo pipefail

cd "$(dirname "$0")/.."

# Three lines a construct: the bash that brought it, the extended regular
# expression (POSIX classes only, so that BSD grep reads it too), and an
# example the expression must match.
# shellcheck disable=SC2016 # the examples are bash, not to be expanded
constructs=(
  "4.0 mapfile/readarray"
  '(^|[^[:alnum:]_])(mapfile|readarray)([^[:alnum:]_]|$)'
  'mapfile -t lines < <(cmd)'

  "4.0 associative arrays, 4.0 case attributes, 4.2 -g, 4.3 namerefs"
  '(^|[^[:alnum:]_])(declare|local|typeset)[[:space:]]+(-[[:alpha:]]+[[:space:]]+)*-[[:alpha:]]*[Agnlu]'
  'local -r x; declare -A seen=()'

  "4.4 local -"
  '(^|[^[:alnum:]_])local[[:space:]]+-([[:space:]]|;|$)'
  'local -'

  "4.0 case modification \${x,,} \${x^^}"
  '\$\{[[:alnum:]_]+(\[[^]]*\])?(,|\^)'
  'echo "${name^^}"'

  "4.4 transformations \${x@Q}"
  '\$\{[[:alnum:]_]+(\[[^]]*\])?@[QEPAaKkUuL]\}'
  'echo "${args[@]@Q}"'

  "4.3 negative subscripts \${a[-1]}"
  '\$\{[[:alpha:]_][[:alnum:]_]*\[-[0-9]'
  'echo "${list[-1]}"'

  "4.0 &>> and |&"
  '&>>|[^|]\|&'
  'cmd |& tee log'

  "4.0 coproc"
  '(^|[^[:alnum:]_])coproc([^[:alnum:]_]|$)'
  'coproc worker { cat; }'

  "4.2 -v, 4.3 -R in tests"
  '(\[\[?|(^|[^[:alnum:]_])test)[[:space:]]+-[vR][[:space:]]'
  'if [[ -v name ]]; then :; fi'

  "4.3 wait -n, 5.0 -f, 5.1 -p"
  '(^|[^[:alnum:]_])wait[[:space:]]+(-[[:alpha:]]+[[:space:]]+)*-[[:alpha:]]*[nfp]'
  'wait -n'

  "4.0 read -i, 4.1 read -N"
  '(^|[^[:alnum:]_])read[[:space:]]+(-[[:alpha:]]+[[:space:]]+)*-[[:alpha:]]*[iN]'
  'read -r -N 1 c'

  "4.2 printf %(...)T"
  '(^|[^[:alnum:]_])printf[[:space:]].*%(-?[0-9]*)\('
  'printf "%(%s)T" -1'

  "4.0 case fall-through ;& and ;;&"
  ';;?&[[:space:]]*$'
  '  a) echo a ;;&'

  "4.0 brace steps and zero padding {1..9..2} {01..10}"
  '\{(-?[0-9]+\.\.-?[0-9]+\.\.|0[0-9]+\.\.)'
  'for i in {01..10}; do :; done'

  "4.1 automatic file descriptors {fd}>"
  '\{[[:alpha:]_][[:alnum:]_]*\}[<>]'
  'exec {fd}>out.log'

  "4.0 BASHPID, 4.1 BASH_XTRACEFD, 5.0 EPOCHSECONDS EPOCHREALTIME BASH_ARGV0, 5.1 SRANDOM"
  '(^|[^[:alnum:]_])(BASHPID|BASH_XTRACEFD|EPOCHSECONDS|EPOCHREALTIME|BASH_ARGV0|SRANDOM)([^[:alnum:]_]|$)'
  't0=$EPOCHSECONDS'

  "4.0+ shell options"
  '(^|[^[:alnum:]_])shopt[[:space:]].*(globstar|lastpipe|autocd|checkjobs|dirspell|direxpand|globasciiranges|inherit_errexit|localvar_inherit|localvar_unset|assoc_expand_once|patsub_replacement|varredir_close|noexpand_translation)'
  'shopt -s globstar nullglob'
)

failed=0

# Every pattern still finds its example.
for (( i = 0; i < ${#constructs[@]}; i += 3 )); do
  if ! grep -qE -- "${constructs[i + 1]}" <<<"${constructs[i + 2]}"; then
    echo "FAILED: bash3-check: the pattern for ${constructs[i]} does not match its example: ${constructs[i + 2]}" >&2
    failed=1
  fi
done

# The scripts: every file under test/ that bash runs, but this one.
scripts=()
while IFS= read -r f; do
  [[ $f == test/bash3-check.sh ]] || scripts+=("$f")
done < <(grep -rlE '^#!.*bash' test | sort)
(( ${#scripts[@]} > 0 )) || { echo "FAILED: bash3-check: no scripts found under test/" >&2; exit 1; }

for f in "${scripts[@]}"; do
  for (( i = 0; i < ${#constructs[@]}; i += 3 )); do
    # Comment lines blanked, not dropped, so that the line numbers hold.
    if hits=$(sed -E 's/^[[:space:]]*#.*//' "$f" | grep -nE -- "${constructs[i + 1]}"); then
      while IFS= read -r hit; do
        echo "FAILED: ${f}:${hit%%:*}: needs bash ${constructs[i]}, and macOS has 3.2: ${hit#*:}" >&2
      done <<<"$hits"
      failed=1
    fi
  done
done

(( failed == 0 )) && echo "ok: ${#scripts[@]} scripts under test/ use none of the $(( ${#constructs[@]} / 3 )) bash 4+ constructs searched for"
exit "$failed"
