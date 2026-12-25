---
layout: default
title: Travoprost
parent: Model Prediction Only (L5)
nav_order: 465
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
description: "Travoprost: predicted new indication Visceral calciphylaxis (evidence level L5). Approved use: Open-angle glaucoma"
monitor_inn: "TRAVOPROST"
predicted_indications: ["visceral calciphylaxis", "arterial thoracic outlet syndrome", "venous thoracic outlet syndrome", "neurogenic thoracic outlet syndrome", "vascular disease", "angiodysplasia of stomach", "blue toe syndrome", "idiopathic spontaneous coronary artery dissection", "lymphangiectasis", "hemangioendothelioma"]
---

# Travoprost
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

## Travoprost: From Open-Angle Glaucoma to Visceral Calciphylaxis
{: .text-alpha }

## One-Sentence Summary

Travoprost is a topical prostaglandin F2-alpha analogue, originally used to lower eye pressure in open-angle glaucoma and ocular hypertension.
The TxGNN model predicts it may be effective for **visceral calciphylaxis**, but **no clinical trials and no publications** support this prediction.
It is a computational prediction only and is not backed by any real-world evidence.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Open-angle glaucoma; ocular hypertension |
| Predicted New Indication | Visceral calciphylaxis |
| TxGNN Prediction Score | 1.0000 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for travoprost: "Travoprost free acid, a prostaglandin analog is a selective FP prostanoid receptor agonist, which is believed to reduce IOP by increasing uveoscleral outflow. The exact mechanism of action is unknown at this time." ([DailyMed: Travoprost Ophthalmic Soluton (travoprost) prescribing information, Sagent Pharmaceuticals](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=498a376e-a74e-48d8-a022-ad15a1ecadb5), label version 2026-09-28; accessed 2026-11-19.) Based on known information, travoprost is a prostaglandin F2-alpha analogue that acts on the FP receptor. Its efficacy in lowering intraocular pressure in glaucoma is well established, but no established mechanistic route to visceral calciphylaxis has been shown.

The original and predicted indications are not closely related. Glaucoma is an eye disease treated with eye drops. Visceral calciphylaxis is a systemic vascular calcification disorder. Systemic exposure after topical eye dosing is minimal, so it is hard to see how the drug could reach the relevant tissues at useful levels. The very high TxGNN score (about 1.0) is not corroborated by any trial or publication, and the mechanism cannot be cross-checked.

Other top-ranked predictions are also computational only, with no supporting evidence and no evident pharmacological rationale. They include arterial, venous and neurogenic thoracic outlet syndrome, angiodysplasia of stomach, blue toe syndrome, spontaneous coronary artery dissection and lymphangiectasis.

The "vascular disease" prediction (rank 5) did return trials and publications. However, all concern glaucoma or ocular hypertension, such as IOP lowering and conjunctival hyperemia as a side effect. They were retrieved through vascular-related terms and do not test a vascular disease indication. The only item with a vascular endpoint, NCT00308945 (n=20), is a physiological measurement of retinal vessel diameter and choroidal blood flow in glaucoma patients.

## Clinical Trial Evidence

Currently no related clinical trials registered for visceral calciphylaxis.

<!-- review:begin nz-ct-20261224-travoprost-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name travoprost and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| vascular disease | [NCT01510145](https://clinicaltrials.gov/study/NCT01510145) | Phase 4 | Completed | 191 | 2012-02 | 2013-05 |
| vascular disease | [NCT02136589](https://clinicaltrials.gov/study/NCT02136589) | Phase 4 | Completed | 40 | 2008-09 | 2008-12 |
| vascular disease | [NCT00308945](https://clinicaltrials.gov/study/NCT00308945) | Phase 4 | Completed | 20 | 2003-11 | 2005-02 |
| vascular disease | [NCT00672997](https://clinicaltrials.gov/study/NCT00672997) | Phase 3 | Completed | 301 | 2008-05 | 2008-12 |
| vascular disease | [NCT00760539](https://clinicaltrials.gov/study/NCT00760539) | Phase 3 | Completed | 87 | 2008-06 | 2008-12 |
| vascular disease | [NCT02140060](https://clinicaltrials.gov/study/NCT02140060) | Phase 2 | Completed | 327 | 2014-06 | 2014-11 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 6 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-travoprost-1 -->

## Literature Evidence

Currently no related literature available for visceral calciphylaxis.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2550091 | Travatan | Travoprost | Eye drops 0.004% | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-travoprost-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for travoprost. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Travoprost is absorbed through the cornea and is hydrolyzed to the active free acid. Data from four multiple dose pharmacokinetic studies (totaling 107 subjects) have shown that plasma concentrations of the free acid are below 0.01 ng/mL (the quantitation limit of the assay) in two-thirds of the subjects. In those individuals with quantifiable plasma concentrations (N = 38), the mean plasma C max was 0.018 ± 0.007 ng/mL (ranged 0.01 to 0.052 ng/mL) and was reached within 30 minutes. From these studies, travoprost is estimated to have a plasma half-life of 45 minutes." |

Source: [DailyMed: travoprost prescribing information, Golden State Medical Supply, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=efe2861a-f7ca-ae06-e053-2995a90a50e9), label version 2026-10-30; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-travoprost-1 -->

<!-- review:begin nz-lsmpc-20261225-travoprost-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Travatan, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Travatan Eye Drops are indicated in adults to decrease elevated intraocular pressure in ocular hypertension and open-angle glaucoma.
> Travatan Eye Drops may be used as first line monotherapy or as adjunctive therapy.

Source: [Travatan — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/t/Travataneyedrop.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2550091; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-travoprost-1 -->

## Safety Considerations

- **Knowledge-graph contraindication signals** (from the TxGNN knowledge graph, not from label text): uveitis, iris disease, ciliary body disease, panuveitis, iritis, cystoid macular edema and macular retinal edema.
- **Drug Interactions**: 49 interactions were recorded, all with an unclassified severity level. Examples include calcitriol, pantoprazole, sucralfate, morphine, metformin, omeprazole, prednisone, simvastatin, acetylsalicylic acid and glyburide.
- **Safety signal from the literature**: a case report (PMID 19107053) describes uveal effusion with exudative retinal detachment induced by topical travoprost in a patient with Sturge-Weber-Krabbe syndrome, a vascular malformation disorder.

Please also refer to the package insert for full warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on model output alone (evidence level L5). There are no trials or publications for visceral calciphylaxis, and no plausible mechanism links a topical ocular prostaglandin analogue to this systemic condition.

<!-- review:begin nz-lic-20261106-travoprost-1 -->

> **Review correction (2026-11-06)**: Originally stated: "There are no trials or publications for visceral calciphylaxis, and no plausible mechanism links a topical ocular prostaglandin analogue to this systemic condition. The only New Zealand authorization has been cancelled." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-travoprost-1 -->

**To proceed, the following is needed:**
- Mechanism of action data, to test whether any link to calcification or vascular pathology exists
- Package insert warnings and contraindications, which are required for safety screening
- Preclinical or mechanistic studies showing relevance to visceral calciphylaxis
- A review of route compatibility, since the drug is formulated as an ophthalmic product
- Re-evaluation of the vascular-related predictions only if new, indication-specific evidence emerges

<!-- review:begin nz-lic-20261201s-travoprost-1 -->

> **Review correction (2026-12-01)**: Originally stated: "since the drug is currently available only as an ophthalmic product" Removed fixed Schedule counts or status (review 2026-12-01): they change with the weekly Pharmac Schedule data. The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261201s-travoprost-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "The only New Zealand authorization has been cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Travoprost Ophthalmic Soluton (travoprost) prescribing information, Sagent Pharmaceuticals](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=498a376e-a74e-48d8-a022-ad15a1ecadb5) |
| 2026-12-01 | "currently available only as an ophthalmic product" → formulated as an ophthalmic product | Corrected | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: travoprost prescribing information, Golden State Medical Supply, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=efe2861a-f7ca-ae06-e053-2995a90a50e9) |
| 2026-12-24 | Registered trials for the predicted indications listed (6 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Travatan added as a quotation | Added a sourced section | [Travatan — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/t/Travataneyedrop.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

