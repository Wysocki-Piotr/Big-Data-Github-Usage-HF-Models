/*
 * NiFi ExecuteScript (Groovy): one decompressed GH Archive hour in, filtered events out (NDJSON).
 *
 * Follows docs/data_analysis_conclusions.md and contracts/gh-events-filtered.schema.json:
 *   1. drops event types and actions that are not needed,
 *   2. flattens each event to the schema of the topic,
 *   3. keeps events that match config/model_families.yaml,
 *   4. sets is_bot.
 * The file is read line by line. Only the matching events (a few hundred per hour) stay in memory,
 * because the third bot rule needs the number of events of each account in the whole hour.
 *
 * Processor properties: families_file, bots_file, stats_file.
 */
import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import org.apache.nifi.processor.io.InputStreamCallback
import org.apache.nifi.processor.io.OutputStreamCallback

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Paths
import java.nio.file.StandardOpenOption
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.regex.Pattern

def flowFile = session.get()
if (flowFile == null) {
    return
}

int MAX_TEXT = 20000
int BOT_EVENTS_PER_HOUR = 100

// null = every action
def ACTIONS = [
    PushEvent                    : null,
    CreateEvent                  : null,
    IssuesEvent                  : ['opened', 'closed', 'reopened'] as Set,
    IssueCommentEvent            : ['created'] as Set,
    PullRequestReviewCommentEvent: ['created'] as Set,
    PullRequestEvent             : ['opened', 'closed', 'merged'] as Set,
    ReleaseEvent                 : ['published'] as Set,
]

/*
 * Reads "  name: 'pattern'  # comment" lines. The file is a flat YAML with single-quoted values and
 * NiFi has no YAML library for scripts. A line in any other form is an error, never skipped silently.
 */
Map<String, String> readPatterns(String path) {
    def patterns = new LinkedHashMap<String, String>()
    new File(path).readLines('UTF-8').eachWithIndex { line, index ->
        if (line.trim().isEmpty() || line.trim().startsWith('#') || line ==~ /\w+:\s*(#.*)?/) {
            return
        }
        def matcher = line =~ /^\s+(\w+):\s*'((?:[^']|'')*)'\s*(?:#.*)?$/
        if (!matcher.matches()) {
            throw new IllegalArgumentException("${path}:${index + 1} is not in the form name: 'pattern'")
        }
        patterns[matcher.group(1)] = matcher.group(2).replace("''", "'")
    }
    if (patterns.isEmpty()) {
        throw new IllegalArgumentException("${path} has no patterns")
    }
    return patterns
}

// Rules from the header of model_families.yaml
Pattern compile(String pattern) {
    return Pattern.compile('(?<![a-z0-9])(?:' + pattern + ')(?![a-z])', Pattern.CASE_INSENSITIVE)
}

String cut(value, int limit) {
    if (value == null) {
        return null
    }
    String text = value.toString()
    if (text.length() <= limit) {
        return text
    }
    // Do not leave half of a character that takes two Java chars (e.g. an emoji)
    return text.substring(0, Character.isHighSurrogate(text.charAt(limit - 1)) ? limit - 1 : limit)
}

try {
    def sources = readPatterns(families_file.evaluateAttributeExpressions(flowFile).value)
    def patterns = sources.collectEntries { name, pattern -> [name, compile(pattern)] }
    // One combined pattern rejects most texts quickly; single patterns are checked only after a match
    Pattern anyPattern = compile(sources.values().collect { "(?:${it})" }.join('|'))

    def knownBots = new File(bots_file.evaluateAttributeExpressions(flowFile).value).readLines('UTF-8')
        .collect { it.trim() }
        .findAll { it && !it.startsWith('#') }
        .collect { it.toLowerCase(Locale.ROOT) } as Set

    long total = 0, afterType = 0, broken = 0
    def eventsPerActor = new HashMap<String, Integer>()
    def hits = []
    String ingestedAt = Instant.now().truncatedTo(ChronoUnit.SECONDS).toString()
    def slurper = new JsonSlurper()

    session.read(flowFile, { input ->
        new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8), 1 << 16).eachLine { line ->
            if (line.isEmpty()) {
                return
            }
            total++
            Map event
            try {
                event = slurper.parseText(line) as Map
            } catch (Exception ignored) {
                broken++
                return
            }
            String login = event.actor?.login ?: ''
            eventsPerActor.merge(login, 1, { a, b -> a + b })

            String type = event.type
            Map payload = event.payload ?: [:]
            if (!ACTIONS.containsKey(type) || (ACTIONS[type] != null && !(payload.action in ACTIONS[type]))) {
                return
            }
            afterType++
            // A few events have an empty repo object and could not meet the schema
            if (!event.repo?.id || !event.repo?.name) {
                return
            }

            Map issue = payload.issue ?: [:]
            Map comment = payload.comment ?: [:]
            Map release = payload.release ?: [:]
            Map pullRequest = payload.pull_request ?: [:]
            boolean isComment = type == 'IssueCommentEvent'

            String ref = payload.ref ?: pullRequest.head?.ref ?: release.tag_name
            // Pushes have the full name (refs/heads/main), other events only the branch
            if (ref?.startsWith('refs/heads/')) {
                ref = ref.substring('refs/heads/'.length())
            }

            String title = issue.title ?: release.name
            String body = cut(comment.body ?: (isComment ? null : issue.body) ?: release.body ?: payload.description, MAX_TEXT)
            String issueBody = isComment ? cut(issue.body, MAX_TEXT) : null

            def texts = [event.repo.name as String, ref, title, body, issueBody].findAll { it }
            if (!texts.any { anyPattern.matcher(it).find() }) {
                return
            }
            def keywords = patterns.findAll { name, pattern -> texts.any { pattern.matcher(it).find() } }
                .collect { it.key }.sort()

            boolean isPullRequest = issue.pull_request != null
            boolean isIssue = type in ['IssuesEvent', 'IssueCommentEvent'] && !isPullRequest
            boolean isNewBranch = type == 'CreateEvent' && payload.ref_type == 'branch'
            hits << [
                event_id         : event.id as String,
                event_type       : type,
                created_at       : event.created_at as String,
                repo_id          : event.repo.id as String,
                repo_name        : event.repo.name as String,
                actor_login      : login,
                action           : ACTIONS[type] == null ? null : payload.action as String,
                ref              : ref,
                is_default_branch: isNewBranch ? (payload.ref == payload.master_branch) : null,
                text_title       : title,
                text_body        : body,
                issue_body       : issueBody,
                issue_number     : isIssue ? issue.number : null,
                labels           : (issue.labels ?: []).collect { it.name as String }.findAll { it != null },
                matched_keywords : keywords,
                is_bot           : false,
                ingested_at      : ingestedAt,
                schema_version   : 1,
            ]
        }
    } as InputStreamCallback)

    hits.each { hit ->
        String login = hit.actor_login
        hit.is_bot = login.endsWith('[bot]') ||
            login.toLowerCase(Locale.ROOT) in knownBots ||
            eventsPerActor[login] > BOT_EVENTS_PER_HOUR
    }

    if (broken > 0) {
        log.warn("${flowFile.getAttribute('filename')}: ${broken} lines are not valid JSON and were skipped".toString())
    }

    // Volumes per hour, for tests and the report
    String hour = flowFile.getAttribute('filename').replace('.json.gz', '').replace('.json', '')
    try {
        def stats = Paths.get(stats_file.evaluateAttributeExpressions(flowFile).value)
        if (!Files.exists(stats)) {
            Files.write(stats, 'hour_utc,all_events,after_type_filter,keyword_hits,hits_by_bots,broken_lines,processed_at\n'.bytes,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND)
        }
        def row = [hour, total, afterType, hits.size(), hits.count { it.is_bot }, broken, ingestedAt].join(',') + '\n'
        Files.write(stats, row.bytes, StandardOpenOption.CREATE, StandardOpenOption.APPEND)
    } catch (IOException e) {
        log.warn("Cannot write filter statistics: ${e.message}".toString())
    }

    if (hits.isEmpty()) {
        log.warn("${hour}: no event matched the filter".toString())
        session.remove(flowFile)
        return
    }

    flowFile = session.write(flowFile, { output ->
        def writer = new BufferedWriter(new OutputStreamWriter(output, StandardCharsets.UTF_8))
        hits.each { hit ->
            writer.write(JsonOutput.toJson(hit))
            writer.write('\n')
        }
        writer.flush()
    } as OutputStreamCallback)
    flowFile = session.putAllAttributes(flowFile, [
        'gh.hour'     : hour,
        'record.count': hits.size() as String,
        'mime.type'   : 'application/json',
    ])
    session.transfer(flowFile, REL_SUCCESS)
} catch (Exception e) {
    log.error("GH filter failed for ${flowFile.getAttribute('filename')}".toString(), e)
    session.transfer(flowFile, REL_FAILURE)
}
