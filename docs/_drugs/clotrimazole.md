---
layout: default
title: Clotrimazole
parent: Model Prediction Only (L5)
nav_order: 114
evidence_level: L5
indication_count: 2
monitor_inn: "CLOTRIMAZOLE"
predicted_indications: ["acne (disease)", "postmenopausal atrophic vaginitis"]
last_modified_at: 2026-11-19
description: "Clotrimazole: predicted new indication acne (disease) (evidence level L5). In New Zealand: 4 Pharmac Schedule items"
---

# Clotrimazole
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **2** 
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

## Clotrimazole: azole antifungal (ergosterol synthesis inhibitor) → acne (disease)
{: .text-alpha }

## One-Sentence Summary

Clotrimazole is a topical azole antifungal that inhibits fungal ergosterol synthesis.
The TxGNN model predicts it may be useful for **acne (disease)**, but only **1 clinical trial** is registered, a suspended trial of a three-drug combination product, and **no publications** directly address acne.
The evidence is therefore thin and indirect.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | acne (disease) |
| TxGNN Prediction Score | 0.9986 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (4 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 4 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for clotrimazole: "Clotrimazole is a broad-spectrum antifungal agent that inhibits the growth of pathogenic yeasts by altering the permeability of cell membranes. The action of clotrimazole is fungistatic at concentrations of drug up to 20 mcg/mL and may be fungicidal in vitro against Candida albicans and other species of the genus Candida at higher concentrations." ([DailyMed: clotrimazole prescribing information, Padagis US LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3f57ef51-8202-4d0b-95a8-d2df468b8d9a), label version 2022-05-31; accessed 2026-11-19.) Clotrimazole is an azole antifungal, a class known to block ergosterol synthesis in fungal cell membranes. It also has some reported anti-inflammatory activity.

A possible link is that yeast overgrowth (Malassezia or Candida) can contribute to acne-like folliculitis. However, acne vulgaris is driven mainly by sebum production, *Cutibacterium acnes* and inflammation, so the connection to an antifungal is indirect. The only registered trial tests a fixed combination of beclomethasone, gentamicin and clotrimazole. This cannot separate the contribution of clotrimazole from that of the corticosteroid and antibiotic.

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT01244256](https://clinicaltrials.gov/study/NCT01244256) | Phase 2/3 | Suspended | 80 | Beclomethasone 0.025% + gentamicin 0.1% + clotrimazole 1% cream in contaminated dermatosis with bilateral symmetrical lesions; no results available, and the combination confounds attribution to clotrimazole |

<!-- review:begin nz-ct-20261224-clotrimazole-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name clotrimazole and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| acne (disease) | [NCT01244256](https://clinicaltrials.gov/study/NCT01244256) | Phase 2/3 | Suspended | 80 | 2007-04 | 2007-09 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 1 record matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-clotrimazole-1 -->

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2184362 | Clomazol | Clotrimazole | Crm 1% | Yes |
| 202223 | Canesten | Clotrimazole | Soln 1% | No |
| 2155656 | Clomazol | Clotrimazole | Vaginal crm 1% with applicators | Yes |
| 2249634 | Clomazol | Clotrimazole | Vaginal crm 2% with applicators | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were found in the interaction database. Examples of those rated **Major** include fentanyl, alfentanil, amiodarone and hydrocodone. Examples rated Moderate include paclitaxel, abemaciclib, acalabrutinib, nifedipine, amlodipine, apixaban, alprazolam, estradiol, levonorgestrel and norethisterone. Examples rated Minor include dolutegravir and amphotericin B.

Please refer to the package insert for other safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
No study directly examines clotrimazole alone in acne. The single registered trial is a suspended, combination-product study with no results, so the evidence level is L5. The high TxGNN score alone is not enough to support moving forward.

**To proceed, the following is needed:**
- Mechanism of action data and a clear biological rationale linking clotrimazole to acne
- Controlled clinical data on clotrimazole as a single agent in acne, or in a defined fungal-associated subtype
- Package insert warnings and contraindications for the marketed products

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: clotrimazole prescribing information, Padagis US LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3f57ef51-8202-4d0b-95a8-d2df468b8d9a) |
| 2026-12-24 | Registered trials for the predicted indications listed (1 record), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

