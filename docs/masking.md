# Masking

Values that look like card or personal data are replaced with `[masked:<rule>]`
before a result reaches the agent. A model provider's logs, the agent's transcript
and whatever the agent pastes into a ticket then hold the label, not the value.

## Where it runs

Two passes:

1. **The tool** decodes payloads that have keys: Kafka message bodies, structured
   log fields, span attributes. A value under a matching key is replaced whole,
   whatever it is: a string, a number, an object.
2. **The server** goes over every string in every result, and every error message,
   and masks it as text. A tool cannot skip this pass. A tool that forgets the
   first pass still does not leak a card number in a log line.

After masking, every string is cut to `limits.text` bytes (2048 by default), and the
whole result must fit in `limits.bytes` (32 KiB), or the call fails with a message
that asks the agent to narrow the window. Cutting happens after masking, so a card
number is never cut in half and left unmasked.

The count of masked values goes to the audit log with each call.

## Rules

Keys, matched by words, so `email` matches `customer_email` and `billingEmail`, and
`pan` does not match `company`:

    password passwd secret token api_key authorization cookie card_number pan
    cvv cvv2 cvc email phone iban ssn first_name last_name full_name birth_date
    date_of_birth dob

Text:

| Rule | What it matches |
|---|---|
| `pan` | 13 to 19 digits that pass the Luhn check and start with 2 to 6, written whole or in groups split by spaces or dashes |
| `email` | an email address |
| `bearer` | `Bearer <token>` |
| `jwt` | a JSON Web Token |

The first digit of a card number is 2 to 6 for every card network. Millisecond and
nanosecond Unix times start with 1, and one in ten of them passes the Luhn check,
so without that rule timestamps in logs would be masked.

## Adding rules

The built-in rules cannot be turned off. The configuration file adds to them:

```yaml
masking:
  keys: [customer_ref, passport]
  patterns:
    - name: account
      regexp: '\bACC-\d{8}\b'
```

Patterns use Go [RE2 syntax](https://github.com/google/re2/wiki/Syntax). A pattern
that does not compile, or matches an empty string, stops the start.

## What it does not catch

- Names, addresses and other free text with no fixed shape: "refund for John Smith"
  stays as it is. Add a pattern when your data has a shape, such as a customer
  number. For logs, where most such text is, a store with `text: template`
  sends the shape of each line instead of its words
  ([logs-and-traces.md](logs-and-traces.md#log-text-as-templates)).
- A card number glued to letters (`card4111111111111111`) or split in a way other
  than spaces and dashes.
- Data under keys the rules do not name. Add the keys your payloads use.

Masking lowers the chance that personal data reaches the model. It does not make
the server safe to point at a system the agent should not see at all.
