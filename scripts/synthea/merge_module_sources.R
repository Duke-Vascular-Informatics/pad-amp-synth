# =============================================================================
# scripts/synthea/merge_module_sources.R — splice a reviewable sub-graph from
# synthea/module_sources/ into the single runtime module
# synthea/modules/pad_amp_dispo.json.
#
# WHY THIS EXISTS
#   Steps 3/4 run exactly ONE workspace-authored module (they pick the study
#   module with `find synthea/modules -name '*.json' | head -1`), and exactly
#   one module may own the index amputation (two owners caused the v1
#   379 -> 196 inflation). So sub-graphs are authored and reviewed as
#   standalone files under synthea/module_sources/ and merged into the runtime
#   module. The v2 sub-graphs were merged by a scripts/merge_v2_modules.py that
#   was never committed; this script is the committed, R replacement, written
#   2026-12-11 for the neuroma sub-graph and usable for the others.
#
# WHAT IT DOES (for one sub-graph)
#   1. Copies every sub-graph state into the runtime module, EXCEPT
#      `Initial`, `Terminal` and the stub states named in --exits (those are
#      standalone-review placeholders for states that already live in the
#      runtime module). An existing state of the same name is REPLACED, so a
#      re-run after editing the sub-graph is idempotent.
#   2. Rewires each hook: --hooks "State:OldTarget>NewTarget,...". The hook
#      state's direct_transition must currently be OldTarget (first merge) or
#      NewTarget (re-run); anything else stops the merge.
#   3. Validates the result: every transition target resolves to a state, no
#      runtime state was removed, and every sub-graph state is reachable from
#      the runtime module's Initial.
#   4. Writes the runtime module back (pretty JSON, 2-space indent).
#
# INPUTS   --source  sub-graph JSON (default synthea/module_sources/pad_amp_neuroma.json)
#          --target  runtime module   (default synthea/modules/pad_amp_dispo.json)
#          --exits   comma-separated stub states to drop (default: the neuroma sub-graph's two)
#          --hooks   comma-separated State:Old>New rewires (default: the neuroma sub-graph's two)
#          --dry_run=true  validate and report, write nothing
# OUTPUTS  The rewritten runtime module. Prints counts only.
# NOTE     jsonlite drops a trailing ".0" from integer-valued numbers on
#          rewrite (e.g. a Delay range "low": 10.0 becomes 10). Synthea reads
#          both identically; the diff noise is expected on the first rewrite.
# RUN      From the repo root, inside the dev container:
#            Rscript scripts/synthea/merge_module_sources.R
# =============================================================================

# =============================================================================
# 1. Arguments
# =============================================================================
args <- commandArgs(trailingOnly = TRUE)
arg <- function(name, default) {
  hit <- grep(paste0("^--", name, "="), args, value = TRUE)
  if (length(hit) == 0) default else sub(paste0("^--", name, "="), "", hit[1])
}
source_path <- arg("source", "synthea/module_sources/pad_amp_neuroma.json")
target_path <- arg("target", "synthea/modules/pad_amp_dispo.json")
exits       <- strsplit(arg("exits", "Post_Index_Inpatient_Delay,Reamp_Already_Occurred_Check"), ",")[[1]]
hooks_raw   <- strsplit(arg("hooks", paste0(
  "Index_Sequence_Complete:Post_Index_Inpatient_Delay>Neuroma_Primary_Eligibility,",
  "Month_Delay:Reamp_Already_Occurred_Check>Neuroma_Month_Entry")), ",")[[1]]
dry_run     <- identical(arg("dry_run", "false"), "true")

# Parse "State:Old>New" into a list of (state, old, new).
hooks <- lapply(hooks_raw, function(h) {
  m <- regmatches(h, regexec("^([^:]+):([^>]+)>(.+)$", h))[[1]]
  if (length(m) != 4) stop("Bad --hooks entry: ", h)
  list(state = m[2], old = m[3], new = m[4])
})

# =============================================================================
# 2. Helpers
# =============================================================================

#' Every transition target named by a state (direct, distributed,
#' conditional, complex, and nested complex/distributed transitions).
#' @param st One state (list, as parsed by jsonlite with simplifyVector = FALSE).
#' @return Character vector of target state names.
targets_of <- function(st) {
  out <- character(0)
  if (!is.null(st$direct_transition)) out <- c(out, st$direct_transition)
  for (key in c("distributed_transition", "conditional_transition")) {
    for (t in st[[key]]) if (!is.null(t$transition)) out <- c(out, t$transition)
  }
  for (t in st$complex_transition) {
    if (!is.null(t$transition)) out <- c(out, t$transition)
    for (d in t$distributions) if (!is.null(d$transition)) out <- c(out, d$transition)
  }
  unique(out)
}

#' States reachable from `start` by following transitions.
reachable <- function(states, start = "Initial") {
  seen <- character(0); queue <- start
  while (length(queue) > 0) {
    s <- queue[1]; queue <- queue[-1]
    if (s %in% seen || is.null(states[[s]])) next
    seen <- c(seen, s)
    queue <- c(queue, setdiff(targets_of(states[[s]]), seen))
  }
  seen
}

# =============================================================================
# 3. Merge
# =============================================================================
target <- jsonlite::read_json(target_path, simplifyVector = FALSE)
source <- jsonlite::read_json(source_path, simplifyVector = FALSE)
before <- names(target$states)

drop   <- c("Initial", "Terminal", exits)
incoming <- source$states[setdiff(names(source$states), drop)]
for (e in exits) {
  if (is.null(target$states[[e]])) stop("Exit stub '", e, "' has no real state in the runtime module.")
}
n_new <- sum(!names(incoming) %in% before)
n_replaced <- sum(names(incoming) %in% before)
for (nm in names(incoming)) target$states[[nm]] <- incoming[[nm]]

# Rewire each hook; refuse if the hook points somewhere unexpected.
for (h in hooks) {
  st <- target$states[[h$state]]
  if (is.null(st)) stop("Hook state '", h$state, "' not found in the runtime module.")
  cur <- st$direct_transition
  if (is.null(cur)) stop("Hook state '", h$state, "' has no direct_transition to rewire.")
  if (identical(cur, h$old)) {
    target$states[[h$state]]$direct_transition <- h$new
  } else if (!identical(cur, h$new)) {
    stop("Hook state '", h$state, "' points to '", cur, "', expected '", h$old, "' or '", h$new, "'.")
  }
}

# =============================================================================
# 4. Validate
# =============================================================================
all_targets <- unique(unlist(lapply(target$states, targets_of)))
dangling <- setdiff(all_targets, names(target$states))
if (length(dangling) > 0) stop("Dangling transition targets: ", paste(dangling, collapse = ", "))
if (length(setdiff(before, names(target$states))) > 0) stop("Merge removed runtime states (should never happen).")
unreached <- setdiff(names(incoming), reachable(target$states))
if (length(unreached) > 0) stop("Sub-graph states unreachable from Initial: ", paste(unreached, collapse = ", "))

message(sprintf("[merge] %s -> %s: %d new states, %d replaced, %d hooks; %d states total; all transitions resolve%s",
                basename(source_path), basename(target_path), n_new, n_replaced, length(hooks),
                length(target$states), if (dry_run) " (dry run, nothing written)" else ""))

# =============================================================================
# 5. Write
# =============================================================================
if (!dry_run) {
  jsonlite::write_json(target, target_path, auto_unbox = TRUE, pretty = 2, digits = NA)
}
