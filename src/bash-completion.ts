export const BASH_COMPLETION = `# OMQueue Bash completion
# Generated for the fixed command grammar shipped with this OMQueue version.

_omqueue_words() {
  COMPREPLY=( $(compgen -W "$1" -- "$cur") )
}

_omqueue_files() {
  local candidate
  COMPREPLY=()
  while IFS= read -r candidate; do
    COMPREPLY[\${#COMPREPLY[@]}]="$candidate"
  done < <(compgen -f -- "$cur")
}

_omqueue_options() {
  local option index used available=""
  for option in $1; do
    used=false
    index=1
    while (( index < COMP_CWORD )); do
      if [[ "\${COMP_WORDS[index]}" == "$option" ]]; then
        used=true
        break
      fi
      (( index += 1 ))
    done
    if [[ "$used" == true ]]; then
      continue
    fi
    if [[ "$option" == "--json" && " \${COMP_WORDS[*]} " == *" --raw "* ]]; then
      continue
    fi
    if [[ "$option" == "--raw" && " \${COMP_WORDS[*]} " == *" --json "* ]]; then
      continue
    fi
    available="$available $option"
  done
  _omqueue_words "$available"
}

# Consume option values before checking exclusions; Labels can contain flags.
_omqueue_schedule_edit_options() {
  local index=1 positional=0 word option supplied=" " available=""
  while (( index < COMP_CWORD )); do
    word="\${COMP_WORDS[index]}"
    if [[ "$word" == "--json" ]]; then
      supplied="$supplied$word "
      (( index += 1 ))
    elif (( positional < 3 )); then
      (( positional += 1, index += 1 ))
    else
      supplied="$supplied$word "
      case "$word" in
        --at|--cron|--tz|--label) (( index += 2 )) ;;
        *) (( index += 1 )) ;;
      esac
    fi
  done
  if (( positional < 3 || index > COMP_CWORD )); then return; fi
  for option in --at --cron --tz --label --clear-label --json --help; do
    [[ "$supplied" == *" $option "* ]] && continue
    case "$option" in
      --at) [[ "$supplied" == *" --cron "* ]] && continue ;;
      --cron) [[ "$supplied" == *" --at "* ]] && continue ;;
      --label) [[ "$supplied" == *" --clear-label "* ]] && continue ;;
      --clear-label) [[ "$supplied" == *" --label "* ]] && continue ;;
    esac
    available="$available $option"
  done
  _omqueue_words "$available"
}

_omqueue_job_states() {
  local states="queued running retry_wait succeeded failed cancel_requested cancelled unknown"
  local prefix="" value="$cur" state matches=""
  if [[ "$cur" == *,* ]]; then
    prefix="\${cur%,*},"
    value="\${cur##*,}"
  fi
  for state in $states; do
    if [[ "$state" == "$value"* ]]; then
      matches="$matches $prefix$state"
    fi
  done
  _omqueue_words "$matches"
}

_omqueue_schedule_statuses() {
  local statuses="enabled disabled completed"
  local prefix="" value="$cur" status matches=""
  if [[ "$cur" == *,* ]]; then
    prefix="\${cur%,*},"
    value="\${cur##*,}"
  fi
  for status in $statuses; do
    if [[ "$status" == "$value"* ]]; then
      matches="$matches $prefix$status"
    fi
  done
  _omqueue_words "$matches"
}

_omqueue() {
  local cur prev command operation position top_level has_json=false index
  local -a logical_words
  COMPREPLY=()
  cur="\${COMP_WORDS[COMP_CWORD]}"
  logical_words=()
  index=1
  while (( index <= COMP_CWORD )); do
    if [[ "\${COMP_WORDS[index]}" == "--json" ]]; then
      has_json=true
    else
      logical_words[\${#logical_words[@]}]="\${COMP_WORDS[index]}"
    fi
    (( index += 1 ))
  done
  command="\${logical_words[0]}"
  operation="\${logical_words[1]}"
  position=$(( \${#logical_words[@]} - 1 ))
  prev=""
  if (( position > 0 )); then
    prev="\${logical_words[position-1]}"
  fi

  if (( position == 0 )); then
    top_level="status check watch event definition schedule trigger job output web daemon startup config"
    if [[ "$has_json" == false ]]; then
      top_level="$top_level completion --json"
    fi
    _omqueue_words "$top_level --help"
    return
  fi

  case "$command" in
    event)
      if (( position == 1 )); then
        _omqueue_words "catch-up --help"
        return
      fi
      ;;
    definition)
      if (( position == 1 )); then
        _omqueue_words "apply enable disable archive restore inspect list revisions readiness export --help"
        return
      fi
      ;;
    schedule)
      if (( position == 1 )); then
        _omqueue_words "edit apply enable disable archive restore inspect list revisions export --help"
        return
      fi
      ;;
    job)
      if (( position == 1 )); then
        _omqueue_words "list inspect cancel retry execution-hold --help"
        return
      fi
      if [[ "$operation" == "execution-hold" && position -eq 2 ]]; then
        _omqueue_words "release --help"
        return
      fi
      ;;
    output)
      if (( position == 1 )); then
        _omqueue_words "read follow --help"
        return
      fi
      ;;
    daemon)
      if (( position == 1 )); then
        _omqueue_words "run --help"
        return
      fi
      ;;
    startup)
      if (( position == 1 )); then
        _omqueue_words "status start restart stop remove --help"
        return
      fi
      ;;
    config)
      if (( position == 1 )); then
        _omqueue_words "validate apply --help"
        return
      fi
      ;;
    completion)
      if [[ "$has_json" == true ]]; then
        return
      fi
      if (( position == 1 )); then
        _omqueue_words "bash zsh --help"
        return
      fi
      if [[ "$operation" == "bash" || "$operation" == "zsh" ]]; then
        _omqueue_options "--help"
      fi
      return
      ;;
  esac

  if [[ "$command $operation" == "schedule edit" ]]; then
    _omqueue_schedule_edit_options
    return
  fi

  if [[ "$prev" == "--state" ]]; then
    _omqueue_job_states
    return
  fi
  if [[ "$command $operation $prev" == "schedule list --status" ]]; then
    _omqueue_schedule_statuses
    return
  fi
  case "$prev" in
    --limit|--cursor|--status|--concurrency-key|--idempotency-key|--recovery-key|--label|--at|--cron|--tz)
      return
      ;;
  esac

  if [[ "$cur" != --* ]]; then
    if [[ "$command" == "definition" && "$operation" == "apply" && position -eq 2 ]]; then
      _omqueue_files
      return
    fi
    if [[ "$command" == "schedule" && "$operation" == "apply" && position -eq 2 ]]; then
      _omqueue_files
      return
    fi
    if [[ "$command" == "config" && ( "$operation" == "validate" || "$operation" == "apply" ) && position -eq 2 ]]; then
      _omqueue_files
      return
    fi
    if [[ "$command" == "trigger" && position -eq 2 ]]; then
      _omqueue_files
      return
    fi
  fi

  case "$command $operation" in
    "status "|"web "*|"daemon run"|"startup status"|"startup start"|"startup restart")
      _omqueue_options "--json --help"
      ;;
    "check "|"event catch-up"|"definition list"|"startup stop"|"startup remove")
      _omqueue_options "--limit --cursor --json --help"
      ;;
    "schedule list")
      _omqueue_options "--status --label --limit --cursor --json --help"
      ;;
    "watch ")
      _omqueue_options "--cursor --json --help"
      ;;
    "definition apply"|"definition archive")
      _omqueue_options "--limit --cursor --json --help"
      ;;
    "definition enable"|"definition disable"|"definition restore"|"definition inspect"|"definition export")
      _omqueue_options "--json --help"
      ;;
    "definition revisions"|"definition readiness"|"schedule revisions")
      _omqueue_options "--limit --cursor --json --help"
      ;;
    "schedule apply"|"schedule enable"|"schedule disable"|"schedule archive"|"schedule restore"|"schedule inspect"|"schedule export")
      _omqueue_options "--json --help"
      ;;
    "trigger "*)
      _omqueue_options "--idempotency-key --label --limit --cursor --json --help"
      ;;
    "job list")
      _omqueue_options "--state --concurrency-key --label --limit --cursor --json --help"
      ;;
    "job inspect"|"job cancel")
      _omqueue_options "--json --help"
      ;;
    "job retry")
      _omqueue_options "--recovery-key --acknowledge-duplicate-effects --json --help"
      ;;
    "output read")
      _omqueue_options "--cursor --raw --json --help"
      ;;
    "output follow")
      _omqueue_options "--raw --json --help"
      ;;
    "config validate"|"config apply")
      _omqueue_options "--json --help"
      ;;
  esac

  if [[ "$command" == "job" && "$operation" == "execution-hold" && "\${logical_words[2]}" == "release" ]]; then
    _omqueue_options "--acknowledge-duplicate-effects --json --help"
  fi
}

complete -o filenames -F _omqueue omqueue
`;
