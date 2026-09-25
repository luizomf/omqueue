export const ZSH_COMPLETION = `# OMQueue Zsh completion
# Generated for the fixed command grammar shipped with this OMQueue version.

_omqueue_zsh_words() {
  compadd -- \${=1}
}

_omqueue_zsh_options() {
  local option
  local -i used_index
  local -a available
  for option in \${=1}; do
    used_index=\${words[(I)$option]}
    if (( used_index > 0 && used_index < CURRENT )); then
      continue
    fi
    if [[ "$option" == "--json" && " \${words[*]} " == *" --raw "* ]]; then
      continue
    fi
    if [[ "$option" == "--raw" && " \${words[*]} " == *" --json "* ]]; then
      continue
    fi
    available+=("$option")
  done
  compadd -- "\${available[@]}"
}

# Native grammar is token/value aware and stops completely at run's delimiter.
_omqueue_zsh_everyday() {
  local -i index=2
  local native word option value_option="" supplied=" " available="" options
  while (( index < CURRENT )) && [[ "\${words[index]}" == "--json" ]]; do
    supplied="$supplied--json "
    (( index += 1 ))
  done
  native="\${words[index]}"
  if (( index >= CURRENT )); then return 1; fi
  case "$native" in
    run) options="--cwd --label --concurrency-key --stdin --json --in --at --cron --tz --late-policy --help --" ;;
    jobs) options="--all --state --concurrency-key --label --limit --cursor --json --help" ;;
    schedules) options="--all --status --label --limit --cursor --json --help" ;;
    logs) options="--raw --json --help" ;;
    *) return 1 ;;
  esac
  (( index += 1 ))
  if [[ "$native" == "logs" ]]; then
    if (( index >= CURRENT )); then return 0; fi
    (( index += 1 ))
  fi
  while (( index < CURRENT )); do
    word="\${words[index]}"
    if [[ "$native" == "run" && "$word" == "--" ]]; then return 0; fi
    supplied="$supplied$word "
    case "$word" in
      --cwd|--label|--concurrency-key|--in|--at|--cron|--tz|--late-policy|--state|--status|--limit|--cursor)
        value_option="$word"
        (( index += 2 )) ;;
      *) (( index += 1 )) ;;
    esac
  done
  if (( index > CURRENT )); then
    case "$value_option" in
      --late-policy) _omqueue_zsh_words "skip fire_once" ;;
      --state) _omqueue_zsh_job_states ;;
      --status) _omqueue_zsh_schedule_statuses ;;
      --cwd) _files -/ ;;
    esac
    return 0
  fi
  for option in \${=options}; do
    [[ "$supplied" == *" $option "* ]] && continue
    case "$option" in
      --in|--at|--cron) [[ "$supplied" == *" --in "* || "$supplied" == *" --at "* || "$supplied" == *" --cron "* ]] && continue ;;
      --tz) [[ "$supplied" == *" --in "* || "$supplied" == *" --at "* ]] && continue ;;
      --all) [[ "$supplied" == *" --state "* || "$supplied" == *" --status "* ]] && continue ;;
      --state|--status) [[ "$supplied" == *" --all "* ]] && continue ;;
      --raw) [[ "$supplied" == *" --json "* ]] && continue ;;
      --json) [[ "$supplied" == *" --raw "* ]] && continue ;;
    esac
    available="$available $option"
  done
  _omqueue_zsh_words "$available"
  return 0
}

# Consume option values before checking exclusions; Labels can contain flags.
_omqueue_zsh_schedule_edit_options() {
  local -i index=2 positional=0
  local word option supplied=" "
  local -a available
  while (( index < CURRENT )); do
    word="\${words[index]}"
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
  if (( positional < 3 || index > CURRENT )); then return; fi
  for option in --at --cron --tz --label --clear-label --json --help; do
    [[ "$supplied" == *" $option "* ]] && continue
    case "$option" in
      --at) [[ "$supplied" == *" --cron "* ]] && continue ;;
      --cron) [[ "$supplied" == *" --at "* ]] && continue ;;
      --label) [[ "$supplied" == *" --clear-label "* ]] && continue ;;
      --clear-label) [[ "$supplied" == *" --label "* ]] && continue ;;
    esac
    available+=("$option")
  done
  compadd -- "\${available[@]}"
}

_omqueue_zsh_job_states() {
  local prefix="" value="$words[CURRENT]" state
  local -a states matches
  states=(queued running retry_wait succeeded failed cancel_requested cancelled unknown)
  if [[ "$value" == *,* ]]; then
    prefix="\${value%,*},"
    value="\${value##*,}"
  fi
  for state in "\${states[@]}"; do
    if [[ "$state" == "$value"* ]]; then
      matches+=("$prefix$state")
    fi
  done
  compadd -- "\${matches[@]}"
}

_omqueue_zsh_schedule_statuses() {
  local prefix="" value="$words[CURRENT]" schedule_status
  local -a statuses matches
  statuses=(enabled disabled completed)
  if [[ "$value" == *,* ]]; then
    prefix="\${value%,*},"
    value="\${value##*,}"
  fi
  for schedule_status in "\${statuses[@]}"; do
    if [[ "$schedule_status" == "$value"* ]]; then
      matches+=("$prefix$schedule_status")
    fi
  done
  compadd -- "\${matches[@]}"
}

_omqueue_zsh() {
  local cur prev command operation top_level word
  local -i index position
  local has_json=false
  local -a logical_words

  cur="\${words[CURRENT]}"
  if _omqueue_zsh_everyday; then return; fi
  for word in "\${words[@]}"; do
    if [[ "$word" == "--json" ]]; then
      has_json=true
    fi
  done
  for (( index = 2; index <= CURRENT; index++ )); do
    word="\${words[index]}"
    if [[ "$word" != "--json" ]]; then
      logical_words+=("$word")
    fi
  done

  command="\${logical_words[1]}"
  operation="\${logical_words[2]}"
  position=$(( \${#logical_words[@]} - 1 ))
  prev=""
  if (( position > 0 )); then
    prev="\${logical_words[position]}"
  fi

  if (( position == 0 )); then
    top_level="run jobs schedules logs status check watch event definition schedule trigger job output web daemon startup config"
    if [[ "$has_json" == false ]]; then
      top_level="$top_level completion --json"
    fi
    _omqueue_zsh_words "$top_level --help"
    return
  fi

  case "$command" in
    event)
      if (( position == 1 )); then
        _omqueue_zsh_words "catch-up --help"
        return
      fi
      ;;
    definition)
      if (( position == 1 )); then
        _omqueue_zsh_words "apply enable disable archive restore inspect list revisions readiness export --help"
        return
      fi
      ;;
    schedule)
      if (( position == 1 )); then
        _omqueue_zsh_words "edit apply enable disable archive restore inspect list revisions export --help"
        return
      fi
      ;;
    job)
      if (( position == 1 )); then
        _omqueue_zsh_words "list inspect cancel retry execution-hold --help"
        return
      fi
      if [[ "$operation" == "execution-hold" && position -eq 2 ]]; then
        _omqueue_zsh_words "release --help"
        return
      fi
      ;;
    output)
      if (( position == 1 )); then
        _omqueue_zsh_words "read follow --help"
        return
      fi
      ;;
    daemon)
      if (( position == 1 )); then
        _omqueue_zsh_words "run --help"
        return
      fi
      ;;
    startup)
      if (( position == 1 )); then
        _omqueue_zsh_words "status start restart stop remove --help"
        return
      fi
      ;;
    config)
      if (( position == 1 )); then
        _omqueue_zsh_words "validate apply --help"
        return
      fi
      ;;
    completion)
      if [[ "$has_json" == true ]]; then
        return
      fi
      if (( position == 1 )); then
        _omqueue_zsh_words "bash zsh --help"
        return
      fi
      if [[ "$operation" == "bash" || "$operation" == "zsh" ]]; then
        _omqueue_zsh_options "--help"
      fi
      return
      ;;
  esac

  if [[ "$command $operation" == "schedule edit" ]]; then
    _omqueue_zsh_schedule_edit_options
    return
  fi

  if [[ "$prev" == "--state" ]]; then
    _omqueue_zsh_job_states
    return
  fi
  if [[ "$command $operation $prev" == "schedule list --status" ]]; then
    _omqueue_zsh_schedule_statuses
    return
  fi
  case "$prev" in
    --limit|--cursor|--status|--concurrency-key|--idempotency-key|--recovery-key|--label|--at|--cron|--tz)
      return
      ;;
  esac

  if [[ "$cur" != --* ]]; then
    if [[ "$command" == "definition" && "$operation" == "apply" && position -eq 2 ]]; then
      _files
      return
    fi
    if [[ "$command" == "schedule" && "$operation" == "apply" && position -eq 2 ]]; then
      _files
      return
    fi
    if [[ "$command" == "config" && ( "$operation" == "validate" || "$operation" == "apply" ) && position -eq 2 ]]; then
      _files
      return
    fi
    if [[ "$command" == "trigger" && position -eq 2 ]]; then
      _files
      return
    fi
  fi

  case "$command $operation" in
    "status "|"web "*|"daemon run"|"startup status"|"startup start"|"startup restart")
      _omqueue_zsh_options "--json --help"
      ;;
    "check "|"event catch-up"|"definition list"|"startup stop"|"startup remove")
      _omqueue_zsh_options "--limit --cursor --json --help"
      ;;
    "schedule list")
      _omqueue_zsh_options "--status --label --limit --cursor --json --help"
      ;;
    "watch ")
      _omqueue_zsh_options "--cursor --json --help"
      ;;
    "definition apply"|"definition archive")
      _omqueue_zsh_options "--limit --cursor --json --help"
      ;;
    "definition enable"|"definition disable"|"definition restore"|"definition inspect"|"definition export")
      _omqueue_zsh_options "--json --help"
      ;;
    "definition revisions"|"definition readiness"|"schedule revisions")
      _omqueue_zsh_options "--limit --cursor --json --help"
      ;;
    "schedule apply"|"schedule enable"|"schedule disable"|"schedule archive"|"schedule restore"|"schedule inspect"|"schedule export")
      _omqueue_zsh_options "--json --help"
      ;;
    "trigger "*)
      _omqueue_zsh_options "--idempotency-key --label --limit --cursor --json --help"
      ;;
    "job list")
      _omqueue_zsh_options "--state --concurrency-key --label --limit --cursor --json --help"
      ;;
    "job inspect"|"job cancel")
      _omqueue_zsh_options "--json --help"
      ;;
    "job retry")
      _omqueue_zsh_options "--recovery-key --acknowledge-duplicate-effects --json --help"
      ;;
    "output read")
      _omqueue_zsh_options "--cursor --raw --json --help"
      ;;
    "output follow")
      _omqueue_zsh_options "--raw --json --help"
      ;;
    "config validate"|"config apply")
      _omqueue_zsh_options "--json --help"
      ;;
  esac

  if [[ "$command" == "job" && "$operation" == "execution-hold" && "\${logical_words[3]}" == "release" ]]; then
    _omqueue_zsh_options "--acknowledge-duplicate-effects --json --help"
  fi
}

if (( ! $+functions[compdef] )); then
  autoload -Uz compinit
  compinit -d /dev/null
fi
compdef _omqueue_zsh omqueue
`;
