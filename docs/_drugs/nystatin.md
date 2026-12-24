---
layout: default
title: Nystatin
parent: Model Prediction Only (L5)
nav_order: 330
evidence_level: L5
indication_count: 9
last_modified_at: 2026-11-24
monitor_inn: "NYSTATIN"
predicted_indications: ["disease of orbital region", "disease of orbital part of eye adnexa", "cystic teratoma", "spinal cord dermoid cyst", "postmenopausal atrophic vaginitis", "biotin metabolic disease", "vulvitis", "commissural lip fistula", "osteoradionecrosis of the mandible"]
description: "Nystatin: predicted new indication Disease of orbital region (evidence level L5). In New Zealand: 6 Pharmac Schedule items"
---

# Nystatin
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

## Nystatin: Disease of orbital region
{: .text-alpha }

## One-Sentence Summary

Nystatin is a polyene antifungal that is marketed in New Zealand in several oral and vaginal forms.
The TxGNN model predicts it may be relevant to **disease of orbital region**, but there are **0 directly relevant clinical trials** and **0 publications** supporting this prediction.
This is a model-only signal with no direct supporting studies.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Disease of orbital region |
| TxGNN Prediction Score | 0.9990 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (6 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 6 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for nystatin: "Nystatin acts by binding to sterols in the cell membrane of susceptible Candida species with a resultant change in membrane permeability allowing leakage of intracellular components. Nystatin exhibits no appreciable activity against bacteria, protozoa, or viruses." ([DailyMed: Nystatin Oral Suspension (nystatin) prescribing information, Xttrium Laboratories, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4a670371-d373-1ba6-e063-6394a90a13b6), label version 2026-02-06; accessed 2026-11-19.) Nystatin is generally understood to bind ergosterol in fungal cell membranes, which disrupts the membrane and kills the fungus. This mechanism is specific to fungal pathogens.

No plausible mechanistic link between this antifungal action and disease of orbital region was identified. The orbital region covers a broad group of conditions (inflammatory, structural, neoplastic and others), and none is shown to involve a fungal target that nystatin could address. The high TxGNN score (0.9990) is a computational association only. It is not supported by any trial or publication on this disease.

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT03178149](https://clinicaltrials.gov/study/NCT03178149) | Phase 1 | Recruiting | 42 | Tests a different investigational agent (ASP7317) in geographic atrophy secondary to age-related macular degeneration. It does not involve nystatin and does not study an orbital disease, so it is not relevant evidence. |

No registered trial directly tests nystatin in disease of orbital region.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 648345 | Nilstat | Nystatin | Cap 500,000 u | No |
| 254851 | Nilstat | Nystatin | Oral liq 100,000 u per ml | Yes |
| 770752 | Nilstat | Nystatin | Tab 500,000 u | No |
| 254908 | Nilstat | Nystatin | Vaginal crm 100,000 u per 5 g with applicator(s) | Yes |
| 2083078 | Viaderm KC | Triamcinolone acetonide with gramicidin, neomycin and nysta… | Crm 1 mg with nystatin 100,000 u, neomycin sulpha… | No |
| 253634 | Kenacomb | Triamcinolone acetonide with gramicidin, neomycin and nysta… | Ear drops 1 mg with nystatin 100,000 u, neomycin… | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

The single-ingredient nystatin products are oral and vaginal forms (the combination products also include a topical cream and ear drops). No ophthalmic or periocular formulation is listed.

<!-- review:begin nz-lic-20261106-nystatin-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All four single-ingredient licences are currently valid. The available forms are oral and vaginal only." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-nystatin-1 -->

<!-- review:begin nz-pk-20261224-nystatin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for nystatin. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Gastrointestinal absorption of nystatin is insignificant. Most orally administered nystatin is passed unchanged in the stool. In patients with renal insufficiency receiving oral therapy with conventional dosage forms, significant plasma concentrations of nystatin may occasionally occur." |

Source: [DailyMed: Nystatin Oral Suspension (nystatin) prescribing information, Xttrium Laboratories, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4a670371-d373-1ba6-e063-6394a90a13b6), label version 2026-02-06; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-nystatin-1 -->

## Safety Considerations

- **Drug Interactions:** The interaction screen returned 100 potential interacting drugs, all with an unclassified severity level. Examples include cyclosporine, fluconazole, erythromycin, azithromycin, tramadol, lorazepam, bortezomib, sildenafil, pravastatin, valsartan and ramipril. Clinical significance has not been graded, so each combination needs individual pharmacist review.

Please refer to the package insert for warnings and contraindications, as this label information is not available in the data compiled for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a model score alone. No trial or publication studies nystatin in disease of orbital region, the only trial retrieved concerns an unrelated drug and condition, and no plausible antifungal mechanism applies. The available New Zealand formulations are also not designed for orbital or ocular use.

**To proceed, the following is needed:**
- A clear definition of which orbital condition is targeted, and whether a fungal component exists
- Preclinical or clinical evidence that nystatin has activity in that condition
- Mechanism of action data and package insert warnings and contraindications
- Assessment of a suitable formulation and route for orbital or periocular use

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All four single-ingredient licences are currently valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Nystatin Oral Suspension (nystatin) prescribing information, Xttrium Laboratories, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4a670371-d373-1ba6-e063-6394a90a13b6) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Nystatin Oral Suspension (nystatin) prescribing information, Xttrium Laboratories, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4a670371-d373-1ba6-e063-6394a90a13b6) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

