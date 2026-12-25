---
layout: default
title: Framycetin
parent: Model Prediction Only (L5)
nav_order: 215
evidence_level: L5
indication_count: 7
last_modified_at: 2026-11-24
description: "Framycetin: predicted new indication Sclerosing cholangitis (evidence level L5). Approved use: Not specified in the licence data compiled for this report (marketed…"
monitor_inn: "framycetin"
predicted_indications: ["sclerosing cholangitis", "urinary tract infection (disease)", "congenital prothrombin deficiency", "Ureaplasma urethritis", "gonococcal urethritis", "uterine inflammatory disease", "xanthogranulomatous pyelonephritis"]
---

# Framycetin
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **7** 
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

## Framycetin: From Topical Antibacterial Use to Sclerosing Cholangitis
{: .text-alpha }

## One-Sentence Summary

Framycetin is an aminoglycoside antibiotic, marketed in New Zealand as ear/eye drops.
The TxGNN model predicts it may be effective for **sclerosing cholangitis**,
but **no clinical trials and no publications** currently support this prediction. It is a model-based hypothesis only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not specified in the licence data compiled for this report (marketed as ear/eye drops) |
| Predicted New Indication | Sclerosing cholangitis |
| TxGNN Prediction Score | 0.9966 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

Detailed mechanism of action data is not available. Based on known information, framycetin is an aminoglycoside antibiotic. Aminoglycosides bind the bacterial 30S ribosomal subunit and block protein synthesis. Framycetin is poorly absorbed when taken orally and is used mainly topically.

A possible link to sclerosing cholangitis is gut-directed antibiotic modulation of the microbiome, an approach explored with oral vancomycin in primary sclerosing cholangitis. No direct evidence supports this for framycetin, and its similarity to the original indication has not been assessed. The prediction should be treated as a hypothesis.

Other predicted indications, all also at L5 with no trials or literature:

| Rank | Predicted Indication | TxGNN Score | Comment |
|------|------|------|------|
| 2 | Urinary tract infection | 0.9942 | Plausible as an aminoglycoside class effect. Systemic use is limited by nephrotoxicity and ototoxicity. |
| 3 | Congenital prothrombin deficiency | 0.9941 | No plausible mechanism. The score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. |
| 4 | Ureaplasma urethritis | 0.9928 | Ureaplasma lacks a cell wall, and aminoglycoside activity against it is generally poor. |
| 5 | Gonococcal urethritis | 0.9928 | Class-level activity only. Poor systemic bioavailability limits use. |
| 6 | Uterine inflammatory disease | 0.9918 | Plausible for polymicrobial infection, but topical-only use limits relevance. |
| 7 | Xanthogranulomatous pyelonephritis | 0.9918 | Plausible against the associated bacteria, but nephrotoxicity is a concern in a diseased kidney. |

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 254894 | Soframycin | Framycetin sulphate | Ear/Eye drops 0.5% | No |
| 208728 | Sofradex | Dexamethasone with framycetin and gramicidin | Ear/Eye drops 500 mcg with framycetin sulphate 5… | No |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

Route compatibility with the predicted indication has not been assessed. A topical ear/eye product is unlikely to reach the biliary tract.

<!-- review:begin nz-lic-20261106-framycetin-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Both authorizations are valid and cover ophthalmic/otic routes only. Route compatibility with the predicted indication has not been assessed." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-framycetin-1 -->

<!-- review:begin nz-lsmpc-20261225-framycetin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Soframycin, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> In the eye: Conjunctivitis, blepharitis, styes, corneal abrasions and burns. Prophylactically following removal of foreign bodies. Also indicated for corneal ulcers.

Source: [Soframycin — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/s/Soframycineyeeardrop.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 254894; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-framycetin-1 -->

## Cytotoxicity

Not applicable. Framycetin is not an antineoplastic drug, so this section is omitted from the assessment.

## Safety Considerations

Please refer to the package insert for safety information.

For context only, aminoglycosides as a class are associated with nephrotoxicity and ototoxicity when absorbed systemically. This is general class knowledge, not drawn from the data compiled for this report. No drug interaction records were found.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by the model score (L5), with no clinical trials or literature. The available formulations are topical ear/eye drops, which are not compatible with a biliary indication. The mechanistic link is speculative.

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (a blocking gap for safety screening)
- Mechanism of action data from DrugBank
- Approved indication text for the two New Zealand licences
- Route compatibility assessment, including whether an oral or systemic formulation would be needed
- A targeted literature search for aminoglycoside or gut-directed antibiotic use in sclerosing cholangitis
- A comparison with better-supported options such as oral vancomycin before any further investment

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Both authorizations are valid and cover ophthalmic/otic routes only" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Soframycin added as a quotation | Added a sourced section | [Soframycin — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/s/Soframycineyeeardrop.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

