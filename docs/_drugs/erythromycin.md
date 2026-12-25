---
layout: default
title: Erythromycin
parent: Model Prediction Only (L5)
nav_order: 183
evidence_level: L5
indication_count: 4
last_modified_at: 2026-11-24
monitor_inn: "ERYTHROMYCIN"
predicted_indications: ["punctate epithelial keratoconjunctivitis", "exposure keratitis", "lymphogranuloma venereum", "necrotizing ulcerative gingivitis"]
description: "Erythromycin: predicted new indication Punctate epithelial keratoconjunctivitis (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Erythromycin
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **4** 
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

## Erythromycin: Punctate epithelial keratoconjunctivitis
{: .text-alpha }

## One-Sentence Summary

Erythromycin is a macrolide antibiotic that is marketed in New Zealand as an intravenous injection.
The TxGNN model predicts it may be useful for **punctate epithelial keratoconjunctivitis** (score 0.9989),
but there are **no registered clinical trials** and only **1 publication**, a general clinical review, linked to this prediction.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Punctate epithelial keratoconjunctivitis |
| TxGNN Prediction Score | 0.9989 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for erythromycin: "Erythromycin acts by inhibition of protein synthesis by binding 50S ribosomal subunits of susceptible organisms. It does not affect nucleic acid synthesis." ([DailyMed: Ery-Tab (erythromycin) prescribing information, Arbor Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=fda44eb6-7901-4b80-ba0b-216f6cacf3fd), label version 2018-12-04; accessed 2026-11-19.) Based on general pharmacology, erythromycin is a macrolide that blocks bacterial protein synthesis by binding the 50S ribosomal subunit. It is active against Gram-positive bacteria such as Staphylococcus, and macrolides are also described as having anti-inflammatory effects and effects on meibomian glands.

Staphylococcal blepharitis is a recognised driver of punctate corneal epithelial disease, so an antibacterial and anti-inflammatory agent is mechanistically plausible. This link is indirect. The only publication retrieved is a review of the diagnosis and management of chronic blepharokeratoconjunctivitis in children, and it is not a study of erythromycin for this condition. The very high score is a computational prediction and not proof of benefit. Because no cited study directly examines erythromycin in punctate epithelial keratoconjunctivitis, the evidence level is L5.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [11495307](https://pubmed.ncbi.nlm.nih.gov/11495307/) | 2001 | Review | Journal of Pediatric Ophthalmology and Strabismus | Describes history, symptoms, clinical signs and treatment of chronic blepharokeratoconjunctivitis in children; not specific to erythromycin |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2270234 | Erythrocin IV | Erythromycin (as lactobionate) | Inj 1 g vial | Yes |
| 2734125 | Amdipharm | Erythromycin (as lactobionate) | Inj 1 g vial | Yes |
| 2734117 | Eritrotex | Erythromycin (as lactobionate) | Inj 500 mg vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-erythromycin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Erythrocin - IV, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Oral erythromycin is not considered to be the antibiotic of choice in severely ill patients.
> Erythrocin IV (sterile erythromycin lactobionate) is indicated in the treatment of infections caused by susceptible strains of the designated organisms in the diseases listed below when oral administration is not possible or when the severity of the infection requires immediate high serum levels of erythromycin.

Source: [Erythrocin - IV — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/e/ErythrocinIVinj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2270234; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-erythromycin-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were found in the interaction database. Examples include major-level interactions with **clarithromycin** and **loperamide**. Moderate-level interactions include famotidine, hydrocortisone, dexamethasone, pioglitazone, aprepitant, cimetidine and chlorpropamide.
- **Conditions of concern recorded for this drug** (not label text): long QT syndrome, torsades de pointes, porphyria, kidney disease, liver disease, myasthenia gravis, hearing disorders and Clostridium difficile colitis, among others.

Please refer to the package insert for full safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is very high, but there are no clinical trials, the single publication is a general paediatric review that does not study erythromycin, and the mechanistic link is indirect. The New Zealand Pharmac Schedule items are all intravenous injections, which are not a natural fit for an eye surface condition.

<!-- review:begin nz-lic-20261124-erythromycin-1 -->

> **Review correction (2026-11-24)**: Originally stated: "The only New Zealand product is an intravenous injection, which is not a natural fit for an eye surface condition." Corrected: the Pharmac Schedule lists more than one erythromycin item, all of them intravenous (lactobionate) injections; the sentence said there was only one product. The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261124-erythromycin-1 -->

**To proceed, the following is needed:**
- Studies that directly test erythromycin (ideally an ophthalmic formulation) in punctate epithelial keratoconjunctivitis
- Mechanism of action data and package insert warnings and contraindications
- Assessment of route and formulation compatibility, since the local product is injectable only
- A safety review of the QT-prolongation risk and the major drug interactions

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Ery-Tab (erythromycin) prescribing information, Arbor Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=fda44eb6-7901-4b80-ba0b-216f6cacf3fd) |
| 2026-11-24 | "The only New Zealand product is an intravenous injection" → "The New Zealand Pharmac Schedule items are all intravenous injections" | Corrected | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Erythrocin - IV added as a quotation | Added a sourced section | [Erythrocin - IV — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/e/ErythrocinIVinj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

