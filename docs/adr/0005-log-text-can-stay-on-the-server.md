# 0005. Log text can stay on the server

Date: 2026-12-25. Status: accepted.

## Context

Masking works by key and by shape. `customer_email` is hidden whatever it holds,
and a card number is found by the Luhn check anywhere. A name inside a sentence
has neither: `charge declined for Maria Lopez, card expired` reaches the agent,
and through it the model provider, as written. Log lines are the largest source
of such sentences the server reads. A database row has columns; a log line is
whatever a developer chose to write.

The agent rarely needs those words. To see that charges fail with "card
expired", it needs the shape of the line, how many lines have it, and the ids
it can join with a table. Structured logging already puts the variable part in
fields: `slog.Error("charge declined", "customer", name)` and Monolog's
`context` keep the message constant.

Ways to take the words out:

- a list of names, or a model that finds them (NER): a dependency, a language
  per team, and the feeling that names are handled when some still pass;
- keep only words seen in many lines of the same answer: a search by trace id
  returns twenty different lines, and every word would be cut;
- send the shape of the line: field values out, message templated.

## Decision

A Loki store can be set to `text: template`. Its lines leave the server as
templates. The default stays `text: full`, so an upgrade does not change what
an existing setup returns.

In a template:

- A field or label keeps its value only when its key is in `keep_keys`, or the
  value is a number, a boolean or null. Any other value becomes `<v>`, and the
  key stays, so the agent sees that a line had a `customer`. The defaults keep
  time, level, service and host labels, codes, routes and keys that end in
  `_id`.
- `msg`, `message`, `error`, `err`, `exception` and `reason` are text, and text
  is templated: uuids, hex ids and numbers as before, quoted strings become
  `<s>`, and a word with a capital letter becomes `<w>` unless it starts the
  message, is all capitals, has a capital inside (PostgreSQL), or is in
  `allow_words`. A line that is neither JSON nor logfmt is text as a whole.
- Masking runs first, as for every result.
- A query may have a stream selector and line filters (`|=`, `!=`, `|~`, `!~`)
  and nothing else. `| json` turns fields into labels, `| line_format` turns a
  field into the line, and `| json level="customer"` renames one: each would
  bring a value back under a name the template keeps.

## Consequences

- A name written in lower case, or at the very start of a message, passes. So
  does a name in a field listed in `keep_keys`. The docs say so, and say that
  the reliable fix is to log variable data in fields.
- Line filters still answer "is this word in the logs?". The mode keeps text
  out of answers by accident; it does not stop an agent that probes on
  purpose. The audit log records every query.
- Error groups collapse further: `declined for <w> <w>` is one group, where it
  was one group per customer.
- An agent that needs the words, such as the exact text of a provider's error,
  gets them only from a store with `text: full`. Both on one server would let
  it pick the full one, so a team that needs both runs two servers.
