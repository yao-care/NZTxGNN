---
layout: default
title: Alglucosidase Alfa
parent: Model Prediction Only (L5)
nav_order: 27
evidence_level: L5
indication_count: 8
last_modified_at: 2026-11-24
description: "Alglucosidase Alfa: predicted new indication Adult polyglucosan body disease (evidence level L5). Approved use: Glycogen storage disease (Pompe disease). The New Zealand licence rec…"
monitor_inn: "ALGLUCOSIDASE ALFA"
predicted_indications: ["adult polyglucosan body disease", "congenital entropion", "congenital ectropion", "congenital Horner syndrome (disease)", "ptosis-vocal cord paralysis syndrome", "camptodactyly, myopia, and fibrosis of the medial rectus muscle of eye", "epiblepharon", "ptosis-strabismus-ectopic pupils syndrome"]
---

# Alglucosidase Alfa
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **8** 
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

## Alglucosidase Alfa: From Glycogen Storage Disease to Adult Polyglucosan Body Disease
{: .text-alpha }

## One-Sentence Summary

Alglucosidase alfa is a recombinant human enzyme originally used to treat glycogen storage disease (Pompe disease, GSD II).
The TxGNN model predicts it may be effective for **adult polyglucosan body disease**, but there are currently **0 clinical trials** and **0 publications** supporting this direction.
The prediction rests on model output alone, and the biological rationale is weak.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Glycogen storage disease (Pompe disease). The New Zealand licence record contains no approved indication text. |
| Predicted New Indication | Adult polyglucosan body disease |
| TxGNN Prediction Score | 0.9947 |
| Evidence Level | L5 (model prediction only) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for alglucosidase alfa: "Pompe disease (acid maltase deficiency, glycogen storage disease type II, GSD II, glycogenosis type II) is an inherited disorder of glycogen metabolism caused by the absence or marked deficiency of the lysosomal enzyme GAA. Alglucosidase alfa provides an exogenous source of GAA." ([DailyMed: Lumizyme (alglucosidase alfa) prescribing information, Genzyme Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d6bfbc45-2d34-439e-8aad-59ee2d53d4df), label version 2025-01-10; accessed 2026-11-19.) Based on known information, alglucosidase alfa is a recombinant human acid alpha-glucosidase (GAA). It breaks down glycogen inside lysosomes and is an established enzyme replacement therapy for Pompe disease.

Adult polyglucosan body disease is caused by a deficiency of the glycogen branching enzyme (GBE1). This produces poorly branched, insoluble polyglucosan that accumulates mainly in the cytosol of neurons and other cells. The shared theme of abnormal glycogen metabolism likely explains the high TxGNN score.

The mechanistic link is nonetheless weak and speculative:
- Lysosomal GAA does not correct the GBE1 defect.
- The enzyme does not readily cross the blood-brain barrier.
- It does not readily reach polyglucosan stored in the cytosol.

The other top-ranked predictions follow the same pattern:
- **Eyelid and ocular conditions** (congenital entropion, congenital ectropion, epiblepharon, congenital Horner syndrome, ptosis-related syndromes, and others): no plausible mechanism links them to enzyme replacement for glycogen storage, so these predictions are probably TxGNN model (deep learning) artifacts.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

Currently no related literature available.

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2500701 | Myozyme | Alglucosidase alfa | Inj 50 mg vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-alglucosidase_alfa-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for alglucosidase alfa. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "The pharmacokinetics of alglucosidase alfa was evaluated in 13 patients with infantile-onset Pompe disease, aged 1 month to 7 months, who received 20 mg/kg (approximately as a 4-hour infusion) or 40 mg/kg (approximately as a 6.5-hour infusion) of alglucosidase alfa every 2 weeks. The measurement of alglucosidase alfa plasma concentration was based on an activity assay using an artificial substrate. Systemic exposure was approximately dose proportional between the 20 and 40 mg/kg doses." |

Source: [DailyMed: Lumizyme (alglucosidase alfa) prescribing information, Genzyme Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d6bfbc45-2d34-439e-8aad-59ee2d53d4df), label version 2025-01-10; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-alglucosidase_alfa-1 -->

<!-- review:begin nz-lsmpc-20261225-alglucosidase_alfa-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Myozyme, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> MYOZYME is indicated for the long-term treatment of patients with a confirmed diagnosis of Pompe disease (acid alfa-glucosidase deficiency).
> myo-ccdsv12-dsv8-02jul25 Page 1

Source: [Myozyme — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/myozymeinf.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2500701; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-alglucosidase_alfa-1 -->

## Safety Considerations

- **Drug Interactions**: No interaction records were found for this drug.

Please refer to the package insert for other safety information, including warnings and contraindications.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by the model score, with no clinical trials or literature. The mechanistic link is weak because lysosomal GAA does not address the GBE1 defect or reach cytosolic polyglucosan.

<!-- review:begin nz-lic-20261031-alglucosidase_alfa-1 -->

> **Review correction (2026-10-31)**: Originally stated: "The mechanistic link is weak because lysosomal GAA does not address the GBE1 defect or reach cytosolic polyglucosan. The only New Zealand licence has been cancelled, so there is no current local supply pathway." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-alglucosidase_alfa-1 -->

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe, as safety screening cannot proceed without them
- Detailed mechanism-of-action data from DrugBank
- Preclinical evidence on whether GAA can reach and degrade polyglucosan in relevant cells or models
- Evaluation of whether a clinical question exists for adult polyglucosan body disease, since the other nine predictions lack credible biological support

<!-- review:begin nz-lic-20261031-alglucosidase_alfa-2 -->

> **Review correction (2026-10-31)**: Originally stated: "Preclinical evidence on whether GAA can reach and degrade polyglucosan in relevant cells or models / A review of current supply and regulatory status in New Zealand, since the only licence is cancelled" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-alglucosidase_alfa-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "The only New Zealand licence has been cancelled, so there is no current local supply pathway" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-10-31 | Removed: "A review of current supply and regulatory status in New Zealand, since the only licence is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism-of-action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Lumizyme (alglucosidase alfa) prescribing information, Genzyme Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d6bfbc45-2d34-439e-8aad-59ee2d53d4df) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Lumizyme (alglucosidase alfa) prescribing information, Genzyme Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d6bfbc45-2d34-439e-8aad-59ee2d53d4df) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Myozyme added as a quotation | Added a sourced section | [Myozyme — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/myozymeinf.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

