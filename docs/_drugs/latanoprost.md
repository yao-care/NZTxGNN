---
layout: default
title: Latanoprost
parent: Model Prediction Only (L5)
nav_order: 261
evidence_level: L5
indication_count: 9
last_modified_at: 2026-11-24
monitor_inn: "LATANOPROST"
predicted_indications: ["visceral calciphylaxis", "hypotrichosis simplex of the scalp", "arterial thoracic outlet syndrome", "venous thoracic outlet syndrome", "neurogenic thoracic outlet syndrome", "congenital hypotrichosis milia", "angiodysplasia of stomach", "blue toe syndrome", "lymphangiectasis"]
description: "Latanoprost: predicted new indication Visceral calciphylaxis (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Latanoprost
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

## Latanoprost: Visceral calciphylaxis
{: .text-alpha }

## One-Sentence Summary

Latanoprost is a prostaglandin F2-alpha analogue originally used to treat open-angle glaucoma and ocular hypertension.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Visceral calciphylaxis |
| TxGNN Prediction Score | 0.9983 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for latanoprost: "Latanoprost is a prostaglandin F 2α analogue that is believed to reduce the intraocular pressure (IOP) by increasing the outflow of aqueous humor. Studies in animals and man suggest that the main mechanism of action is increased uveoscleral outflow." ([DailyMed: Xelpros (latanoprost) prescribing information, Sun Pharmaceutical Industries, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=34ad5cf6-4df0-4104-bddd-4c7631133ded), label version 2025-12-18; accessed 2026-11-19.) Based on known pharmacology, latanoprost is a prostaglandin F2-alpha analogue that lowers intraocular pressure (IOP) by increasing uveoscleral outflow.

Hereditary glaucoma shares the feature of elevated IOP with open-angle glaucoma, which makes the prediction biologically plausible. The high score is probably driven largely by its similarity to the already established glaucoma indication.

There are important caveats. Primary congenital glaucoma is typically caused by developmental abnormalities of the trabecular meshwork and anterior chamber angle, and it is often managed surgically. Medical efficacy is therefore uncertain, and the prediction is a research hypothesis rather than a supported finding.

### Other Predicted Indications (Lower Priority)

The model also ranked the following conditions. None has any trial or literature support in the compiled data.

| Rank | Predicted Indication | Score | Assessment |
|------|------|------|------|
| 2 | Visceral calciphylaxis | 0.9983 | No clear mechanistic link; Hold |
| 3 | Hypotrichosis simplex of the scalp | 0.9981 | Plausible: prostaglandin analogues stimulate hair growth (eyelash hypertrichosis is a known effect of latanoprost); Research Question |
| 4 | Arterial thoracic outlet syndrome | 0.9978 | Mechanical compression disorder; Hold |
| 6 | Neurogenic thoracic outlet syndrome | 0.9972 | No plausible mechanism; Hold |
| 7 | Congenital hypotrichosis milia | 0.9971 | Speculative hair-growth rationale; Research Question |
| 8 | Angiodysplasia of stomach | 0.9970 | No established role; minimal systemic exposure from eye drops; Hold |
| 9 | Blue toe syndrome | 0.9969 | Minimal systemic exposure; Hold |
| 10 | Lymphangiectasis | 0.9967 | No established role; Hold |

Among these, the hair-growth disorders (ranks 3 and 7) have the most mechanistic plausibility, but this comes from background pharmacology rather than evidence in the compiled data.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2553139 | Teva | Latanoprost | Eye drops 0.005% | Yes |
| 2597861 | Arrow - Lattim | Latanoprost with timolol | Eye drops 0.005% with timolol 0.5% | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

All available dosage forms are ophthalmic.

<!-- review:begin nz-lic-20261031-latanoprost-1 -->

> **Review correction (2026-10-31)**: Originally stated: "The only available licence is cancelled, so no latanoprost product is currently authorised in New Zealand according to the data compiled. All available dosage forms are ophthalmic." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-latanoprost-1 -->

<!-- review:begin nz-pk-20261224-latanoprost-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for latanoprost. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Latanoprost is absorbed through the cornea where the isopropyl ester prodrug is hydrolyzed to the acid form to become biologically active." |
| Distribution | "The distribution volume in humans is 0.16 ± 0.02 L/kg. The acid of latanoprost can be measured in aqueous humor during the first 4 hours, and in plasma only during the first hour after local administration." |
| Metabolism | "Latanoprost, an isopropyl ester prodrug, is hydrolyzed by esterases in the cornea to the biologically active acid. The active acid of latanoprost reaching the systemic circulation is primarily metabolized by the liver to the 1,2-dinor and 1,2,3,4-tetranor metabolites via fatty acid β-oxidation." |
| Excretion | "The elimination of the acid of latanoprost from human plasma is rapid (t 1/2 = 17 min) after both intravenous and topical administration. Systemic clearance is approximately 7 mL/min/kg." |

Source: [DailyMed: latanoprost prescribing information, Aurobindo Pharma Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=19cdfef0-b770-4758-8f59-1769e4b6119c), label version 2024-09-27; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-latanoprost-1 -->

## Safety Considerations

- **Disease associations flagged in the knowledge graph (contraindication edges, not label text)**: uveitis, iris disease, ciliary body disease, panuveitis, macular retinal edema, cystoid macular edema, iritis, conjunctivitis, and acute contagious conjunctivitis. These indicate caution in patients with active intraocular inflammation or macular oedema risk and should be verified against the product label.
- **Drug Interactions**: The interaction screen returned 100 potential interacting drugs (the first 20 are listed in the compiled data, for example calcitriol, glimepiride, doxycycline, atropine, metformin, omeprazole, prednisone, simvastatin). All are of unknown severity level, so their clinical significance cannot be judged from these data.

Package insert warnings and contraindications were not available. Please refer to the package insert for complete safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**

<!-- review:begin nz-lic-20261031-latanoprost-2 -->

> **Review correction (2026-10-31)**: Originally stated: "**Rationale:** The only New Zealand licence is cancelled, and congenital forms of glaucoma are often surgically managed, so medical efficacy is uncertain." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-latanoprost-2 -->

**To proceed, the following is needed:**
- Systematic literature and trial registry search specific to latanoprost in hereditary/congenital glaucoma, including paediatric data
- Package insert warnings and contraindications from Medsafe (a blocking gap for safety screening)
- Mechanism of action data from DrugBank
- Clarification of the regulatory pathway
- Paediatric-specific safety and dosing assessment
- If hair-growth indications are of interest, a separate review of the prostaglandin analogue literature on hypotrichosis

<!-- review:begin nz-lic-20261106-latanoprost-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the regulatory pathway, given the cancelled licence" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-latanoprost-3 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "The only available licence is cancelled, so no latanoprost product is currently authorised in New Zealand according to the data compiled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-10-31 | Removed: "The only New Zealand licence is cancelled, and congenital forms of glaucoma are often surgically managed, so medical efficacy is uncertain" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "given the cancelled licence" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Xelpros (latanoprost) prescribing information, Sun Pharmaceutical Industries, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=34ad5cf6-4df0-4104-bddd-4c7631133ded) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: latanoprost prescribing information, Aurobindo Pharma Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=19cdfef0-b770-4758-8f59-1769e4b6119c) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

