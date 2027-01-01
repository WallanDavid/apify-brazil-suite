# Brazil CNPJ Registry Validator & Lookup

Validates Brazilian CNPJs and returns public company data from BrasilAPI, with ReceitaWS as fallback.

- **Formats:** numeric and alphanumeric CNPJs (`12.ABC.345/01DE-35`), with or without punctuation, in upper or lower case.
- **Company data only:** partners (`qsa`), CPF, e-mail and phone are dropped.
- **Limits:** 25 unique CNPJs per run, at least 1 second between upstream calls.
- **Price:** US$ 0.0008 per CNPJ found. Invalid numbers and upstream failures are not charged.

Input:

```json
{ "cnpjs": ["00.000.000/0001-91"] }
```

Run the tests with `python -m pytest`.
