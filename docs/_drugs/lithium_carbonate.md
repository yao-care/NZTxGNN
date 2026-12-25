---
layout: default
title: Lithium Carbonate
parent: Model Prediction Only (L5)
nav_order: 274
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "LITHIUM CARBONATE"
predicted_indications: ["pseudoachondroplasia", "acromesomelic dysplasia, Hunter-Thompson type", "colobomatous microphthalmia-rhizomelic dysplasia syndrome", "brachyolmia", "myosclerosis", "brachyolmia-amelogenesis imperfecta syndrome", "brachydactyly-syndactyly syndrome", "Behr syndrome", "WHIM syndrome", "combined immunodeficiency due to moesin deficiency"]
description: "Lithium Carbonate: predicted new indication Pseudoachondroplasia (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Lithium Carbonate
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

## Lithium Carbonate: Pseudoachondroplasia
{: .text-alpha }

## One-Sentence Summary

Lithium carbonate is a mood stabiliser originally used for bipolar disorder and related affective disorders. The TxGNN model predicts it may be effective for **pseudoachondroplasia**, a rare skeletal dysplasia. However, there are **0 clinical trials** and **0 publications** supporting this specific prediction, so it rests on the model score alone.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Pseudoachondroplasia |
| TxGNN Prediction Score | 0.9998 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of lithium carbonate as: Inositol-1(or 4)-monophosphatase 1 inhibitor; Glycogen synthase kinase-3 inhibitor ([ChEMBL CHEMBL1200826 (lithium carbonate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1200826), CC BY-SA 3.0; accessed 2026-12-01.) Based on known information, lithium is an established mood stabiliser, and its efficacy in bipolar disorder is well recognised. The scores come from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

A speculative mechanistic link is lithium's inhibition of GSK-3β and modulation of Wnt signalling, which may affect chondrocyte function. Pseudoachondroplasia is caused by COMP gene mutations that lead to endoplasmic reticulum stress and chondrocyte death. No direct evidence connects lithium to this mechanism, so the prediction should be read as a hypothesis only.

The other top-ranked predictions are also rare skeletal or developmental conditions (for example acromesomelic dysplasia Hunter-Thompson type, brachyolmia and brachydactyly-syndactyly syndrome). They share the same pattern: high model scores, no trials, and only indirect Wnt/BMP signalling arguments. The model's high scores for this cluster likely reflect network proximity rather than a demonstrated biological basis.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

Currently no related literature available for pseudoachondroplasia.

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 733393 | Douglas | Lithium carbonate | Cap 250 mg | Yes |
| 260851 | Priadel | Lithium carbonate | Tab long-acting 400 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-lithium_carbonate-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for lithium carbonate. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "After oral administration, lithium is reported to be completely absorbed in the upper gastrointestinal tract. Peak serum concentrations (T max ) occur 0.25 to 3 hours after oral administration of immediate release preparations and 2 to 6 hours after sustained-release preparations." |
| Distribution | "The distribution space of lithium approximates that of total body water, and the plasma protein binding is negligible. After equilibrium, the apparent volume of distribution is 0.7 to 1 L/kg." |
| Metabolism | "Lithium is not metabolized." |
| Excretion | "Lithium is primarily excreted in urine, proportionally to its serum concentration. Lithium is filtered by the glomerulus, and 80% is reabsorbed by passive diffusion in the proximal tubule." |

Source: [DailyMed: lithium carbonate prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=803eab29-0d0a-4df0-b504-bcd85ec01ead), label version 2026-07-21; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-lithium_carbonate-1 -->

<!-- review:begin nz-lsmpc-20261225-lithium_carbonate-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Priadel, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> 1. Treatment of mania and hypomania.
> 2. Treatment of patients with recurrent bipolar depression, for which treatment with other antidepressants has been unsuccessful.

Source: [Priadel — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/priadeltab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 260851; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-lithium_carbonate-1 -->

## Safety Considerations

- **Disease contraindications (from the knowledge graph, not label text)**: kidney disease, hypothyroidism (including myxedema and congenital hypothyroidism), diabetes insipidus (including central and neurohypophyseal forms), heart conduction disease, sudden cardiac arrest, cognitive disorder, psoriasis (including parapsoriasis), and pyoureter.
- **Drug Interactions**: 100 interactions were found in total. The first 20 retrieved include:
  - **Major**: bupropion, lorcaserin
  - **Moderate**: acarbose, famotidine, albiglutide, alogliptin, metformin, pioglitazone, loperamide, mesalazine, morphine, balsalazide, metronidazole, canagliflozin, chlorpropamide, potassium citrate, clarithromycin
  - **Minor**: doxycycline, epinephrine, acetylsalicylic acid

Package insert warnings were not available. Please refer to the package insert for further safety information. Lithium has a narrow therapeutic window, so any use would need careful monitoring.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by a model score (0.9998), with no clinical trials or literature for pseudoachondroplasia and only a speculative mechanistic link. Lithium is marketed in New Zealand and the available safety data are incomplete.

<!-- review:begin nz-lic-20261106-lithium_carbonate-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Lithium is marketed in New Zealand, with 2 valid licences of 2, and the available safety data are incomplete." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-lithium_carbonate-1 -->

**To proceed, the following is needed:**
- Preclinical evidence that lithium or GSK-3β/Wnt modulation affects COMP-related chondrocyte ER stress or growth plate function
- Detailed mechanism of action data
- Package insert warnings and contraindications (a blocking gap for safety screening)
- A risk-benefit assessment for a paediatric skeletal population, including renal, thyroid and serum-level monitoring

<!-- review:begin nz-lic-20261106-lithium_carbonate-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Package insert warnings and contraindications (a blocking gap for safety screening) / Assessment of the regulatory pathway, given that both New Zealand licences are cancelled" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-lithium_carbonate-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "with 2 valid licences of 2" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Assessment of the regulatory pathway, given that both New Zealand licences are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-01 | "Detailed mechanism of action data is not available for this drug" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt (revised 2026-12-01; earlier version kept in the record) | [ChEMBL CHEMBL1200826 (lithium carbonate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1200826) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: lithium carbonate prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=803eab29-0d0a-4df0-b504-bcd85ec01ead) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Priadel added as a quotation | Added a sourced section | [Priadel — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/priadeltab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

