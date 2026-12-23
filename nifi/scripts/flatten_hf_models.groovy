/*
 * NiFi ExecuteScript (Groovy): one page of the Hugging Face /api/models answer in, records in the format
 * of contracts/hf-models-snapshots.schema.json out (NDJSON).
 *
 * Attributes read: hf.mode (top | recent), hf.page, hf.since, snapshot_date, Link (response header).
 * Attribute written: hf.next_url, set only when the next page is needed.
 *
 * Processor properties: top_pages, max_recent_pages.
 */
import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import org.apache.nifi.processor.io.InputStreamCallback
import org.apache.nifi.processor.io.OutputStreamCallback

import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.temporal.ChronoUnit

def flowFile = session.get()
if (flowFile == null) {
    return
}

try {
    List models = null
    session.read(flowFile, { input ->
        models = new JsonSlurper().parse(new InputStreamReader(input, StandardCharsets.UTF_8)) as List
    } as InputStreamCallback)

    boolean isTop = flowFile.getAttribute('hf.mode') == 'top'
    int page = flowFile.getAttribute('hf.page') as int
    String since = flowFile.getAttribute('hf.since')
    // Models are sorted by lastModified, so the first older one ends the "recent" part
    def selected = isTop ? models : models.findAll { it.lastModified >= since }

    // Header names are lower case in HTTP/2
    String link = flowFile.attributes.find { it.key.equalsIgnoreCase('link') }?.value ?: ''
    def next = link =~ /<([^>]+)>;\s*rel="next"/
    boolean needMore = isTop ? page < (top_pages.value as int) : (selected.size() == models.size() && !models.isEmpty())
    if (!isTop && needMore && page >= (max_recent_pages.value as int)) {
        log.warn('Stopped after max_recent_pages, the list of modified models is incomplete')
        needMore = false
    }
    String nextUrl = needMore && next.find() ? next.group(1) : null

    String ingestedAt = Instant.now().truncatedTo(ChronoUnit.SECONDS).toString()
    String snapshotDate = flowFile.getAttribute('snapshot_date')
    flowFile = session.write(flowFile, { output ->
        def writer = new BufferedWriter(new OutputStreamWriter(output, StandardCharsets.UTF_8))
        selected.each { model ->
            writer.write(JsonOutput.toJson([
                model_id          : model.id,
                created_at        : model.createdAt,
                tags              : model.tags ?: [],
                likes             : model.likes ?: 0,
                downloads_30d     : model.downloads ?: 0,
                downloads_all_time: model.downloadsAllTime ?: 0,
                snapshot_date     : snapshotDate,
                ingested_at       : ingestedAt,
                schema_version    : 1,
            ]))
            writer.write('\n')
        }
        writer.flush()
    } as OutputStreamCallback)

    flowFile = session.putAttribute(flowFile, 'record.count', selected.size() as String)
    flowFile = session.putAttribute(flowFile, 'mime.type', 'application/json')
    if (nextUrl) {
        flowFile = session.putAttribute(flowFile, 'hf.next_url', nextUrl)
    } else {
        flowFile = session.removeAttribute(flowFile, 'hf.next_url')
    }
    session.transfer(flowFile, REL_SUCCESS)
} catch (Exception e) {
    log.error('Cannot read the Hugging Face answer', e)
    session.transfer(flowFile, REL_FAILURE)
}
