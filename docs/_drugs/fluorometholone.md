---
layout: default
title: Fluorometholone
parent: Model Prediction Only (L5)
nav_order: 206
evidence_level: L5
indication_count: 9
last_modified_at: 2026-11-24
monitor_inn: "FLUOROMETHOLONE"
predicted_indications: ["postinfectious vasculitis", "post-bacterial disorder", "otitis externa", "infective urethral stricture", "post-infectious syndrome", "punctate epithelial keratoconjunctivitis", "infection-related hemolytic uremic syndrome", "Chagas cardiomyopathy", "glaucomatocyclitic crisis"]
description: "Fluorometholone: predicted new indication Postinfectious vasculitis (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Fluorometholone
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

## Fluorometholone: Postinfectious vasculitis
{: .text-alpha }

## One-Sentence Summary

Fluorometholone is a topical ocular corticosteroid, originally used for inflammatory eye conditions such as uveitis, iritis, iridocyclitis and allergic conjunctivitis.
The TxGNN model predicts it may be effective for **postinfectious vasculitis**, but there are **0 clinical trials** and **0 publications** supporting this prediction, so it rests on model output alone.
Among the other top-ranked predictions, only **punctate epithelial keratoconjunctivitis** has any related literature (2 indirect papers).

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Postinfectious vasculitis |
| TxGNN Prediction Score | 0.9991 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for fluorometholone: "Corticosteroids inhibit the inflammatory response to a variety of inciting agents and probably delay or slow healing. They inhibit the edema, fibrin deposition, capillary dilation, leukocyte migration, capillary proliferation, fibroblast proliferation, deposition of collagen, and scar formation associated with inflammation. […] In clinical studies of documented steroid-responders, fluorometholone demonstrated a significantly longer average time to produce a rise in intraocular pressure than dexamethasone phosphate; however, in a small percentage of individuals, a significant rise in intraocular pressure occurred within one week." ([DailyMed: Fluorometholone Ophthalmic Suspension (fluorometholone) prescribing information, Amneal Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e7988a3b-e432-4d42-a8d2-63ca017e6a01), label version 2026-08-12; accessed 2026-11-19.) Based on known pharmacology, fluorometholone is a synthetic glucocorticoid that acts on the glucocorticoid receptor (NR3C1). Its efficacy in ocular inflammation is established, so a general anti-inflammatory effect is mechanistically plausible in other inflammatory conditions.

For postinfectious vasculitis, however, the link is weak. It is a systemic condition, whereas fluorometholone is formulated only as 0.1% eye drops, which give minimal systemic exposure. No clinical or literature evidence supports its use here, and no suitable route of administration has been identified.

Other top-ranked predictions are mechanistically closer to the current uses:

- **Lens-induced iridocyclitis** and **glaucomatocyclitic crisis** are anterior uveitis-type conditions that overlap the original indications. No direct evidence exists, and corticosteroids can raise intraocular pressure, which matters especially in glaucoma-associated disease.
- **Punctate epithelial keratoconjunctivitis** is an ocular surface inflammatory condition and is biologically plausible. Steroid use in infectious keratoconjunctivitis needs caution because of infection risk.
- **Otitis externa** has a plausible mechanism, since topical corticosteroids are used in otic preparations (usually combined with anti-infectives). Fluorometholone itself has no evidence and is formulated as an ophthalmic product.
- Systemic or non-specific predictions (post-bacterial disorder, post-infectious syndrome, infection-related haemolytic uraemic syndrome, Chagas cardiomyopathy, infective urethral stricture) have no supporting evidence, and topical ocular dosing is poorly matched to them.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

For the top prediction (postinfectious vasculitis), currently no related literature is available.

Two papers were retrieved for the rank 6 prediction, punctate epithelial keratoconjunctivitis. They are related but not direct evidence for fluorometholone:

<!-- review:begin nz-lic-20261106-fluorometholone-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Both authorizations are cancelled, and the records contain no approved indication text." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-fluorometholone-1 -->

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [34011737](https://pubmed.ncbi.nlm.nih.gov/34011737/) | 2021 | Review | Indian Journal of Ophthalmology | Characterizes the sequelae of microsporidial keratoconjunctivitis and outlines its management |
| [35128186](https://pubmed.ncbi.nlm.nih.gov/35128186/) | 2021 | Cohort | Journal of Current Ophthalmology | Uses anterior segment OCT to describe the phases of epidemic keratoconjunctivitis and the effect of topical steroid on its course |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 264415 | FML | Fluorometholone | Eye drops 0.1% | Yes |
| 284866 | Flucon | Fluorometholone | Eye drops 0.1% | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-lsmpc-20261225-fluorometholone-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for FML, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> For steroid responsive inflammation of the palpebral and bulbar conjunctiva, cornea and anterior segment of the globe.

Source: [FML — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/FMLdrops.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 264415; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-fluorometholone-1 -->

## Safety Considerations

- **Contraindications (knowledge graph, not label text)**: the knowledge graph links fluorometholone to the following conditions as contraindications:
  - Ocular: herpes simplex virus keratitis, open-angle glaucoma, ocular hypertension, eye infectious disease, conjunctivitis, fungal infection of the eye, viral eye infection, ocular tuberculosis, corneal pigmentation
  - Metabolic and other: diabetes mellitus, diabetic ketoacidosis, porphyria (including inherited porphyria and porphyrin metabolism disease), G6PD deficiency, glycogen storage disease, cystinuria, galactosemia
- **Drug Interactions**: 11 potential interacting drugs were identified, all with unclassified severity. They are doxycycline, salbutamol, cyclosporine, acetaminophen, digoxin, brimonidine, cephalexin, alendronic acid, acyclovir, diazepam and fenofibrate.

Package insert warnings and contraindications could not be retrieved. Please refer to the package insert for full safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction for postinfectious vasculitis is based on the model score alone (L5), with no trials or literature. A topical ocular steroid is poorly matched to a systemic disease. The anterior uveitis-type predictions (lens-induced iridocyclitis, glaucomatocyclitic crisis) and punctate epithelial keratoconjunctivitis are better-grounded research questions, but they too lack direct evidence.

<!-- review:begin nz-lic-20261106-fluorometholone-2 -->

> **Review correction (2026-11-06)**: Originally stated: "A topical ocular steroid is poorly matched to a systemic disease, and both New Zealand licences are cancelled." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-fluorometholone-2 -->

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (currently a blocking gap for safety screening)
- Detailed mechanism of action data from DrugBank
- Direct clinical or literature evidence for any candidate indication
- An assessment of route and formulation compatibility, since only ophthalmic eye drops existed
- For ocular candidates, a plan for monitoring intraocular pressure and infection risk
- Clarification of whether any product could be re-supplied

<!-- review:begin nz-lic-20261106-fluorometholone-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of why the licences were cancelled and whether any product could be re-supplied" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-fluorometholone-3 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Both authorizations are cancelled, and the records contain no approved indication text" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "and both New Zealand licences are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "why the licences were cancelled and" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Fluorometholone Ophthalmic Suspension (fluorometholone) prescribing information, Amneal Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e7988a3b-e432-4d42-a8d2-63ca017e6a01) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for FML added as a quotation | Added a sourced section | [FML — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/FMLdrops.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

