---
layout: default
title: Dexamethasone Phosphate
parent: Model Prediction Only (L5)
nav_order: 164
evidence_level: L5
indication_count: 9
drugbank_id: DB01234
monitor_inn: "Dexamethasone"
predicted_indications: ["alopecia mucinosa", "telogen effluvium", "Quinquaud's folliculitis decalvans", "alopecia antibody deficiency", "hereditary hypotrichosis with recurrent skin vesicles", "alopecia-intellectual disability-hypergonadotropic hypogonadism syndrome", "atrichia with papular lesions", "alopecia universalis onychodystrophy vitiligo", "prolapse of lacrimal gland"]
last_modified_at: 2026-12-22
description: "Dexamethasone Phosphate: predicted new indication Alopecia mucinosa (evidence level L5). In New Zealand: 11 Pharmac Schedule items"
---

# Dexamethasone Phosphate
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **9** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Dexamethasone Phosphate: Alopecia mucinosa
{: .text-alpha }

## One-Sentence Summary

Dexamethasone Phosphate is a synthetic glucocorticoid with well-established anti-inflammatory and immunosuppressive properties in clinical use globally.
However, **no TxGNN predictions were generated** for this compound in the current evidence pack — the `predicted_indications` array is empty.
As a result, this report cannot perform a drug repurposing analysis, and a **Hold** decision is issued pending data remediation.

---

## Quick Overview

| Item | Content |
|------|---------|
| Original Indication | Not recorded in the local data |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (11 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 11 |
| Predicted New Indication | Alopecia mucinosa |
| TxGNN Prediction Score | 0.9999 |
| Evidence Level | — (no predictions to evaluate) |
| Taiwan Market Status | ✗ Not Marketed |
| Number of Authorizations | 11 |
| Recommended Decision | **Hold** |

---

## Why is This Prediction Reasonable?

> This section cannot be completed. No predicted indications were returned by the TxGNN model for Dexamethasone Phosphate.
>
According to the Mechanism of Action section of the US FDA-approved prescribing information for dexamethasone phosphate: "Dexamethasone, a corticosteroid, has been shown to suppress inflammation by inhibiting multiple inflammatory cytokines resulting in decreased edema, fibrin deposition, capillary leakage and migration of inflammatory cells." ([DailyMed: Ozurdex (dexamethasone) prescribing information, Allergan, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4b204f44-6e8a-4d17-803c-268f0b04679f), label version 2026-03-11; accessed 2026-12-21.) Without both a target indication and an MOA, mechanistic bridging analysis is not possible.
>
> Once TxGNN predictions are generated and DrugBank MOA data is retrieved, this section can be populated.

---

## Clinical Trial Evidence

Currently no predicted indication to anchor clinical trial evidence. Please re-run the evidence pipeline after TxGNN predictions are available.

---

## Literature Evidence

Currently no predicted indication to anchor literature evidence. Please re-run the evidence pipeline after TxGNN predictions are available.

---

## Taiwan Market Information

> Note: The TFDA query returned `result_count: 0`. This may indicate the drug is registered under a different INN variant or brand name. Cross-checking against "Dexamethasone Sodium Phosphate" or formulation-specific entries is recommended.

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 207446 | Maxidex | Dexamethasone | Eye drops 0.1% | Yes |
| 207373 | Maxidex | Dexamethasone | Eye oint 0.1% | Yes |
| 2529610 | Ozurdex | Dexamethasone | Ocular implant 700 mcg | Yes |
| 344842 | Biomed | Dexamethasone | Oral liq 1 mg per ml | Yes |
| 2490218 | Dexmethsone | Dexamethasone | Tab 0.5 mg | Yes |
| 2490226 | Dexmethsone | Dexamethasone | Tab 4 mg | Yes |
| 2690527 | Dexamethasone Medsurge | Dexamethasone phosphate | Inj 4 mg per ml, 1 ml ampoule | Yes |
| 2690535 | Dexamethasone Medsurge | Dexamethasone phosphate | Inj 4 mg per ml, 2 ml ampoule | Yes |
| 208728 | Sofradex | Dexamethasone with framycetin and gramicidin | Ear/Eye drops 500 mcg with framycetin sulphate 5… | No |
| 207454 | Maxitrol | Dexamethasone with neomycin sulphate and polymyxin B sulpha… | Eye drops 0.1% with neomycin sulphate 0.35% and p… | Yes |
| 207381 | Maxitrol | Dexamethasone with neomycin sulphate and polymyxin B sulpha… | Eye oint 0.1% with neomycin sulphate 0.35% and po… | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

> Please refer to the package insert for safety information.
> All safety fields (key warnings, contraindications, drug interactions) returned no data in this evidence pack. The TFDA package insert query returned `result_count: 1` — manual extraction from that document is required (see DG001 remediation below).

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The evidence pack contains no TxGNN predictions and no original indication data, making it impossible to perform a drug repurposing assessment. The two blocking data gaps must be resolved before this candidate can advance.

**To proceed, the following is needed:**

1. **[Blocking — DG001]** Download and parse the TFDA package insert PDF to extract approved indication text, key warnings, and contraindications.
2. **[High — DG002]** Query DrugBank API for Dexamethasone Phosphate (or its parent compound Dexamethasone, DB01234) to retrieve MOA, pharmacodynamics, and drug categories.
3. Consider querying under "dexamethasone" (parent compound) rather than the phosphate ester form.
4. **[Advisory]** Verify TFDA query logic: the zero-result TFDA search may reflect an INN mismatch. Re-query with "dexamethasone" or "地塞米松" to check for existing licenses.
5. Once predictions are available, re-run the full evidence collection pipeline (clinical trials + PubMed literature) against the top-ranked predicted indication.

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "> Additionally, detailed mechanism of action data is not available in the current evidence pack (DG002: High severity data gap)" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Ozurdex (dexamethasone) prescribing information, Allergan, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4b204f44-6e8a-4d17-803c-268f0b04679f) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

