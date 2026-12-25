---
layout: default
title: Metyrapone
parent: Model Prediction Only (L5)
nav_order: 298
evidence_level: L5
indication_count: 9
last_modified_at: 2026-11-24
description: "Metyrapone: predicted new indication Exercise-induced malignant hyperthermia (evidence level L5). Approved use: Not stated in the New Zealand license record (clinical use: diagnosti…"
monitor_inn: "METYRAPONE"
predicted_indications: ["exercise-induced malignant hyperthermia", "King-Denborough syndrome", "central core myopathy", "moderate multiminicore disease with hand involvement", "congenital multicore myopathy with external ophthalmoplegia", "myopathy, centronuclear", "familial periodic paralysis", "renal tubular acidosis", "malignant hyperthermia of anesthesia"]
---

# Metyrapone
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

## Metyrapone: From Cortisol Synthesis Inhibition to Exercise-Induced Malignant Hyperthermia
{: .text-alpha }

## One-Sentence Summary

Metyrapone is an 11-beta-hydroxylase inhibitor, used as a diagnostic tool for hypothalamic-pituitary function and occasionally to treat Cushing's syndrome.
The TxGNN model predicts it may be effective for **exercise-induced malignant hyperthermia**,
but there are currently **0 clinical trials** and **0 publications** supporting this prediction. It is a model-based prediction only (TxGNN, deep learning).

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not stated in the New Zealand license record (clinical use: diagnostic testing of hypothalamic-pituitary function; occasional treatment of Cushing's syndrome) |
| Predicted New Indication | Exercise-induced malignant hyperthermia |
| TxGNN Prediction Score | 0.9995 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for metyrapone: "The pharmacological effect of Metopirone is to reduce cortisol and corticosterone production by inhibiting the 11-beta-hydroxylation reaction in the adrenal cortex. Removal of the strong inhibitory feedback mechanism exerted by cortisol results in an increase in adrenocorticotropic hormone (ACTH) production by the pituitary." ([DailyMed: Metopirone (metyrapone) prescribing information, ESTEVE PHARMACEUTICALS, S.A.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4046b167-7a46-8f4a-e063-6394a90a147f), label version 2026-05-19; accessed 2026-11-19.) From the pharmacology data, metyrapone targets CYP11B1 (11-beta-hydroxylase) and CYP11B2 (aldosterone synthase), reducing cortisol synthesis. This is the basis for its use in testing pituitary-adrenal function and in Cushing's syndrome.

The predicted indication has no established link to this mechanism. Malignant hyperthermia is driven mainly by dysregulated calcium release through the skeletal muscle ryanodine receptor (RYR1). The high score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

The other top predictions form a cluster of RYR1-related muscle disorders:
- Malignant hyperthermia susceptibility
- King-Denborough syndrome
- Central core myopathy
- Multiminicore disease
- Centronuclear myopathy
- Malignant hyperthermia of anaesthesia

None has any supporting trial or literature. Two other predictions are speculative: renal tubular acidosis (via accumulation of mineralocorticoid precursors) and familial periodic paralysis (via steroid influence on potassium handling).

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

For the top prediction, no related literature is available.

The only related publication across the top 10 predictions concerns a different predicted condition, familial periodic paralysis (rank 8):

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [4322666](https://pubmed.ncbi.nlm.nih.gov/4322666/) | 1971 | Mechanistic/physiological study (type not confirmed) | The Journal of Clinical Investigation | In a patient with hyperkalaemic periodic paralysis, attacks were induced by potassium chloride, corticotropin-gel and glucocorticoids, but not by mineralocorticoids or by ACTH plus metyrapone. This is indirect evidence at best, not a therapeutic trial. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 388130 | Metopirone | Metyrapone | Cap 250 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-metyrapone-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for metyrapone. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "The time to peak plasma concentration of metyrapone is approximately 1 hour after oral administration." |
| Elimination | "The mean (± SD) terminal elimination half‑lives of metyrapone and its active metabolite metyrapol are 1.9 (± 0.7) hours and approximately 4 hours, respectively." |
| Excretion | "Following administration of metyrapone 750 mg every 4 hours, approximately 5.3% of the dose was excreted in urine as unchanged and 38.5% as its active metabolite metyrapol within 72 hours after the first dose." |

Source: [DailyMed: Metopirone (metyrapone) prescribing information, ESTEVE PHARMACEUTICALS, S.A.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4046b167-7a46-8f4a-e063-6394a90a147f), label version 2026-05-19; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-metyrapone-1 -->

<!-- review:begin nz-lsmpc-20261225-metyrapone-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Metopirone, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> METOPIRONE is a diagnostic drug for testing the function of the anterior pituitary-adrenal axis. It can also be used for therapeutic purposes.

Source: [Metopirone — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/metopironecap.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 388130; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-metyrapone-1 -->

## Safety Considerations

- **Contraindications (from the knowledge graph, not label text)**: Metyrapone is linked to contraindications in adrenal insufficiency conditions, including Addison disease, chronic primary adrenal insufficiency, adrenal insufficiency, adrenocortical insufficiency, congenital adrenal hyperplasia, familial glucocorticoid deficiency, X-linked adrenal hypoplasia congenita, familial adrenal hypoplasia with absent pituitary luteinizing hormone, and inherited isolated adrenal insufficiency due to partial CYP11A1 deficiency.
- **Drug Interactions**: 10 moderate-level interactions were identified:
  - Estrogens: ethinylestradiol, estradiol (including topical), conjugated estrogens (including topical), mestranol, esterified estrogens, and estrone sulfate (including topical)
  - Cyproheptadine

  In addition, pharmacology data confirm that metyrapone targets CYP11B1 and CYP11B2.

Package insert warnings and contraindications were not available for this report. Please refer to the package insert for further safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by the TxGNN model score (L5). There are no clinical trials or publications for the top prediction, and no plausible mechanistic link between 11-beta-hydroxylase inhibition and RYR1-mediated calcium dysregulation. The contraindications involve adrenal insufficiency.

<!-- review:begin nz-lic-20261106-metyrapone-1 -->

> **Review correction (2026-11-06)**: Originally stated: "The drug is marketed in New Zealand (1 valid licence of 1), and the contraindications involve adrenal insufficiency." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-metyrapone-1 -->

**To proceed, the following is needed:**
- Mechanistic evidence connecting steroidogenesis inhibition to malignant hyperthermia pathophysiology, or preclinical studies in a relevant model
- Detailed mechanism of action data (MOA)
- The Medsafe package insert, to check warnings and contraindications
- Confirmation of the original approved indication and the regulatory status in New Zealand
- A review of whether any better-supported prediction should be prioritised over the RYR1-related cluster

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "he drug is marketed in New Zealand (1 valid licence of 1), and t" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Metopirone (metyrapone) prescribing information, ESTEVE PHARMACEUTICALS, S.A.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4046b167-7a46-8f4a-e063-6394a90a147f) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Elimination, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Metopirone (metyrapone) prescribing information, ESTEVE PHARMACEUTICALS, S.A.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4046b167-7a46-8f4a-e063-6394a90a147f) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Metopirone added as a quotation | Added a sourced section | [Metopirone — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/metopironecap.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

