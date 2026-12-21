---
layout: default
title: Diclofenac Sodium
parent: Model Prediction Only (L5)
nav_order: 168
evidence_level: L5
indication_count: 10
drugbank_id: DB00586
monitor_inn: "Diclofenac"
predicted_indications: ["hypotrichosis simplex of the scalp", "acromesomelic dysplasia, Hunter-Thompson type", "pseudoachondroplasia", "brachyolmia", "brachyolmia-amelogenesis imperfecta syndrome", "congenital hypotrichosis milia", "myosclerosis", "diffuse alopecia areata", "juvenile idiopathic arthritis", "WHIM syndrome"]
last_modified_at: 2026-12-22
description: "Diclofenac Sodium: predicted new indication Hypotrichosis simplex of the scalp (evidence level L5). In New Zealand: 11 Pharmac Schedule items"
---

# Diclofenac Sodium
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **10** 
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

## Diclofenac Sodium: Hypotrichosis simplex of the scalp
{: .text-alpha }

## One-Sentence Summary

Diclofenac Sodium is a well-established non-steroidal anti-inflammatory drug (NSAID), widely used for pain and inflammatory conditions worldwide.
However, **the TxGNN pipeline returned no predicted new indications** for this compound in the current evidence pack.
Without a repurposing target, clinical trial evidence, or literature linkage, a full evaluation cannot be completed at this stage.

---

## Quick Overview

| Item | Content |
|------|---------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Hypotrichosis simplex of the scalp |
| TxGNN Prediction Score | 0.9969 |
| Evidence Level | L5 — Model prediction not generated; no supporting studies |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (11 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 11 |
| Number of Authorisations | 11 |
| Recommended Decision | **Hold** |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2694352 | Diclofenac Devatis | Diclofenac sodium | Eye drops 0.1%, single dose | Yes |
| 2694360 | Diclofenac Devatis | Diclofenac sodium | Eye drops 0.1%, single dose | Yes |
| 263486 | Voltaren | Diclofenac sodium | Inj 25 mg per ml, 3 ml ampoule | Yes |
| 747750 | Voltaren | Diclofenac sodium | Suppos 100 mg | Yes |
| 645931 | Voltaren | Diclofenac sodium | Suppos 12.5 mg | Yes |
| 645958 | Voltaren | Diclofenac sodium | Suppos 25 mg | Yes |
| 747742 | Voltaren | Diclofenac sodium | Suppos 50 mg | Yes |
| 269905 | Voltaren D | Diclofenac sodium | Tab 50 mg dispersible | Yes |
| 2355981 | Diclofenac Sandoz | Diclofenac sodium | Tab EC 25 mg | Yes |
| 2356007 | Diclofenac Sandoz | Diclofenac sodium | Tab EC 50 mg | Yes |
| 2140276 | Voltaren SR | Diclofenac sodium | Tab long-acting 75 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

> **Note:** Diclofenac Sodium is a globally common NSAID with regulatory approval in many jurisdictions. Manual verification against Medsafe's online register is recommended before drawing conclusions.

---

## Safety Considerations

Safety data (key warnings, contraindications, and drug interactions) was not successfully mapped from the package insert or DDI database into this evidence pack.

> Please refer to the approved package insert and Medsafe product monograph for safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The evidence pack contains no TxGNN-predicted indications, no populated original indication text, no safety data, and no New Zealand licensing records — making it impossible to conduct a meaningful repurposing evaluation at this time.

**To proceed, the following is needed:**

- **Resolve pipeline mapping failure**: DrugBank and TFDA package insert queries both returned 1 result (`result_status: success`) but no data was written into `drug.original_moa`, `drug.drugbank_id`, or `taiwan_regulatory.licenses` — investigate the ETL step between raw query results and Evidence Pack serialisation
- **Retrieve MOA from DrugBank**: The DrugBank query succeeded — extract mechanism of action (COX-1/COX-2 inhibition), categories, and approved indications from the cached result
- **Re-run DDI query**: DDI returned `not_found` — consider querying under alternate drug names (e.g. "diclofenac", "voltaren") and verifying the drug name normalisation step
## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

