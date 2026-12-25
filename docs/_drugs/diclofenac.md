---
layout: default
title: Diclofenac
parent: Model Prediction Only (L5)
nav_order: 148
drugbank_id: DB00586
evidence_level: L5
indication_count: 10
monitor_inn: "Diclofenac"
predicted_indications: ["hypotrichosis simplex of the scalp", "acromesomelic dysplasia, Hunter-Thompson type", "pseudoachondroplasia", "brachyolmia", "brachyolmia-amelogenesis imperfecta syndrome", "congenital hypotrichosis milia", "myosclerosis", "diffuse alopecia areata", "juvenile idiopathic arthritis", "WHIM syndrome"]
last_modified_at: 2026-11-24
description: "Diclofenac: predicted new indication hypotrichosis simplex of the scalp (evidence level L5). In New Zealand: 11 Pharmac Schedule items"
---

# Diclofenac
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

## Diclofenac: non-selective COX inhibitor (NSAID) → hypotrichosis simplex of the scalp
{: .text-alpha }

## One-Sentence Summary

Diclofenac is a non-steroidal anti-inflammatory drug (NSAID) that inhibits the COX-1 and COX-2 enzymes.
The TxGNN model predicts it may be effective for **hypotrichosis simplex of the scalp**, with a score of **0.9969**.
There are **no clinical trials and no publications** supporting this prediction, so it rests on model output alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | hypotrichosis simplex of the scalp |
| TxGNN Prediction Score | 0.9969 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (11 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 11 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for diclofenac: "Diclofenac has analgesic, anti-inflammatory, and antipyretic properties. The mechanism of action of diclofenac, like that of other NSAIDs, is not completely understood but involves inhibition of cyclooxygenase (COX-1 and COX-2)." ([DailyMed: Diclofenac Sodium Delayed Release (diclofenac sodium) prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=10991fe6-fafd-49af-9684-83b447c19c67), label version 2026-06-29; accessed 2026-11-19.) Based on pharmacology data, diclofenac acts on COX-1 and COX-2, reducing prostaglandin-mediated inflammation and pain. It also interacts with other targets, including TRPM3, PPARG, ASIC3 and the SLC36A1 amino acid transporter.

Hypotrichosis simplex of the scalp is a hereditary hair loss disorder of genetic origin. No plausible link between COX inhibition and this condition was identified. The high score is therefore a model prediction only, and the mechanistic rationale is weak. The result should be treated as a hypothesis, not as a supported repurposing opportunity.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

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

Brands and products include Voltaren, Voltaren D, Voltaren SR, Diclofenac Sandoz and Diclofenac Devatis. Approved indication text is not recorded in the local data.

<!-- review:begin nz-lic-20261106-diclofenac-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Local records show 11 licences for single-ingredient diclofenac products, in several dosage forms: suppositories (12.5, 25, 50 and 100 mg), dispersible tablets, enteric-coated tablets, long-acting tablets, injection and single-dose eye drops. Brands and products include Voltaren, Voltaren D, Voltaren SR, Diclofenac Sandoz and Diclofenac Devatis." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-diclofenac-1 -->

<!-- review:begin nz-pk-20261224-diclofenac-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for diclofenac (listed in the United States as diclofenac potassium). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "The apparent volume of distribution (V/F) of diclofenac potassium is 1.3 L/kg. Diclofenac is more than 99% bound to human serum proteins, primarily to albumin." |
| Metabolism | "Five diclofenac metabolites have been identified in human plasma and urine. The metabolites include 4'-hydroxy-, 5-hydroxy-, 3'-hydroxy-, 4',5-dihydroxy- and 3'-hydroxy-4'-methoxy diclofenac." |
| Excretion | "Diclofenac is eliminated through metabolism and subsequent urinary and biliary excretion of the glucuronide and the sulfate conjugates of the metabolites. Little or no free unchanged diclofenac is excreted in the urine." |

Source: [DailyMed: diclofenac potassium prescribing information, Strides Pharma Science Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2184805c-b9b3-4be8-8726-4ce1b1197477), label version 2026-06-29; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-diclofenac-1 -->

<!-- review:begin nz-lsmpc-20261225-diclofenac-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Voltaren SR, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Treatment of:
> • Inflammatory and degenerative forms of rheumatism: rheumatoid arthritis, ankylosing spondylitis, osteoarthritis and spondylarthritis, painful syndromes of the vertebral column, non- articular rheumatism.
> • Post-traumatic and post-operative pain, inflammation, and swelling, e.g. following dental or orthopaedic surgery.
> • Painful and/or inflammatory conditions in gynaecology, e.g. primary dysmenorrhoea or adnexitis.

Source: [Voltaren SR — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/voltarensrtab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2140276; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-diclofenac-1 -->

## Safety Considerations

- **Drug interactions:** The pharmacology data list diclofenac interactions with COX-1, COX-2, TRPM3, PPARG, ASIC3 and the SLC36A1 transporter. These are target-level interactions and carry no severity grading.

Please refer to the package insert for further safety information, including warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has a high model score but no clinical trials or literature, and no plausible mechanistic link between COX inhibition and a hereditary hair loss disorder. Evidence is limited to model prediction (L5).

**To proceed, the following is needed:**
- Preclinical or mechanistic evidence linking diclofenac to hair follicle biology or this condition
- Detailed mechanism-of-action data
- Package insert warnings and contraindications from Medsafe
- Any clinical or observational data in this condition

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Local records show 11 licences for single-ingredient diclofenac products, in several dosage forms: suppositories (12.5, 25, 50 and 100 mg), " | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism-of-action data for diclofenac are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Diclofenac Sodium Delayed Release (diclofenac sodium) prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=10991fe6-fafd-49af-9684-83b447c19c67) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: diclofenac potassium prescribing information, Strides Pharma Science Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2184805c-b9b3-4be8-8726-4ce1b1197477) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Voltaren SR added as a quotation | Added a sourced section | [Voltaren SR — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/voltarensrtab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

