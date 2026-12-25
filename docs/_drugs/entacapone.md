---
layout: default
title: Entacapone
parent: Model Prediction Only (L5)
nav_order: 178
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "ENTACAPONE"
predicted_indications: ["PLA2G6-associated neurodegeneration", "Rasmussen subacute encephalitis", "myelitis", "paralysis agitans, juvenile, of Hunt", "transaldolase deficiency", "lethal infantile mitochondrial myopathy", "Lewy body dementia", "fructose-1,6-bisphosphatase deficiency", "polymicrogyria, perisylvian, with cerebellar hypoplasia and arthrogryposis", "progressive supranuclear palsy-corticobasal syndrome"]
description: "Entacapone: predicted new indication PLA2G6-associated neurodegeneration (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Entacapone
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

## Entacapone: PLA2G6-associated neurodegeneration
{: .text-alpha }

## One-Sentence Summary

Entacapone is a COMT inhibitor originally used for Parkinson disease and related parkinsonian syndromes.
The TxGNN model predicts it may be effective for **PLA2G6-associated neurodegeneration**,
but **no clinical trials and no publications** currently support this specific prediction, so it rests on model output alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | PLA2G6-associated neurodegeneration |
| TxGNN Prediction Score | 0.9976 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for entacapone: "Entacapone is a selective and reversible inhibitor of COMT. In mammals, COMT is distributed throughout various organs with the highest activities in the liver and kidney. COMT also occurs in the heart, lung, smooth and skeletal muscles, intestinal tract, reproductive organs, various glands, adipose tissue, skin, blood cells, and neuronal tissues, especially in glial cells." ([DailyMed: entacapone prescribing information, Rising Pharma Holdings, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ee02a04a-4b42-4cfa-8d9d-b1459c0ee9fd), label version 2026-02-16; accessed 2026-11-19.) Based on known pharmacology, entacapone is a catechol-O-methyltransferase (COMT) inhibitor. It prolongs the action of levodopa, and its efficacy in Parkinson disease is established.

PLA2G6-associated neurodegeneration includes infantile neuroaxonal dystrophy and PLA2G6-related dystonia-parkinsonism. A rationale therefore exists for the parkinsonian features only, where extending levodopa exposure could help symptomatically. Entacapone would not address the underlying defect in lipid metabolism and membrane remodelling. This is essentially a symptomatic, not disease-modifying, hypothesis, and it is untested.

Other top-ranked predictions vary widely in plausibility:
- **Juvenile parkinsonism (paralysis agitans, juvenile, of Hunt, score 0.9960)** is closely related to the original indications, so the dopaminergic rationale is plausible, but the prediction is largely label-adjacent.
- **Lewy body dementia (0.9925)** shares alpha-synuclein pathology and dopaminergic deficits with Parkinson disease, but the supporting evidence is indirect and preclinical (L4).
- **Progressive supranuclear palsy-corticobasal syndrome (0.9904)** responds poorly to dopaminergic therapy, so the rationale is weak.
- **Rasmussen subacute encephalitis (0.9973), myelitis (0.9963), transaldolase deficiency (0.9943), lethal infantile mitochondrial myopathy (0.9928), fructose-1,6-bisphosphatase deficiency (0.9922) and polymicrogyria, perisylvian, with cerebellar hypoplasia and arthrogryposis (0.9906)** show no plausible mechanistic link to COMT inhibition. These scores come from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

## Clinical Trial Evidence

Currently no related clinical trials registered for PLA2G6-associated neurodegeneration.

For other top-ranked predictions, the only linked trials are not therapeutic studies of entacapone:

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT04246437](https://clinicaltrials.gov/study/NCT04246437) | Phase 1 | Recruiting | 40 | [18F]F-DOPA PET imaging in autonomic failure (alpha-synucleinopathies). A diagnostic imaging study, linked to Lewy body dementia only through shared disease context |
| [NCT02994719](https://clinicaltrials.gov/study/NCT02994719) | N/A | Active, not recruiting | 120 | Observational gait pattern analysis in neurological disease, including parkinsonian disorders. Does not test entacapone (linked to PSP-corticobasal syndrome) |

## Literature Evidence

Currently no related literature available for PLA2G6-associated neurodegeneration.

For Lewy body dementia, the only related publications are preclinical:

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [39259788](https://pubmed.ncbi.nlm.nih.gov/39259788/) | 2024 | Preclinical (iPSC organoid) | Science Advances | Cortical organoids with SNCA triplication model alpha-synuclein pathology in Lewy body disease and were used to identify candidate therapeutic drugs |
| [23913715](https://pubmed.ncbi.nlm.nih.gov/23913715/) | 2013 | In vitro | J Neurosci Res | Examined the effects of antiparkinsonian agents on beta-amyloid and alpha-synuclein oligomer formation in vitro |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2685299 | Entacapone Viatris | Entacapone | Tab 200 mg | Yes |
| 2696541 | Stalevo | Levodopa with carbidopa and entacapone | Tab 100 mg with carbidopa 25 mg and entacapone 20… | Yes |
| 2696568 | Stalevo | Levodopa with carbidopa and entacapone | Tab 150 mg with carbidopa 37.5 mg and entacapone… | Yes |
| 2696576 | Stalevo | Levodopa with carbidopa and entacapone | Tab 200 mg with carbidopa 50 mg and entacapone 20… | Yes |
| 2696533 | Stalevo | Levodopa with carbidopa and entacapone | Tab 50 mg with carbidopa 12.5 mg and entacapone 2… | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-entacapone-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for entacapone. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Effect on the Pharmacokinetics of Levodopa and its Metabolites When 200 mg entacapone is administered together with levodopa and carbidopa, it increases the area under the curve (AUC) of levodopa by approximately 35% and the elimination half-life of levodopa is prolonged from 1.3 hours to 2.4 hours. In general, the average peak levodopa plasma concentration and the time of its occurrence (T max of 1 hour) are unaffected. The onset of effect occurs after the first administration and is maintained during long-term treatment. Studies in Parkinson's disease patients suggest that the maximal effect occurs with 200 mg entacapone." |

Source: [DailyMed: entacapone prescribing information, Rising Pharma Holdings, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ee02a04a-4b42-4cfa-8d9d-b1459c0ee9fd), label version 2026-02-16; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-entacapone-1 -->

<!-- review:begin nz-lsmpc-20261225-entacapone-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Entacapone Viatris, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Entacapone Viatris is indicated as an adjunct to standard preparations of levodopa/benserazide or levodopa/carbidopa for use in patients with Parkinson's disease and end-of-dose motor fluctuations, who cannot be stabilized on those combinations.

Source: [Entacapone Viatris — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/e/EntacaponeViatrisTab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2685299; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-entacapone-1 -->

## Safety Considerations

Package insert warnings and contraindications were not available in the data compiled for this report. Please refer to the package insert for safety information.

- **Contraindications suggested by the knowledge graph** (not label text, so they need verification against the approved product information): multiple system atrophy, orthostatic hypotension, postural orthostatic tachycardia syndrome, drug-induced dyskinesia, epilepsy, liver disease, kidney disease, gallbladder disease, peptic or gastric ulcer, open-angle and angle-closure glaucoma, psychotic and other mental disorders (including schizoaffective and schizophreniform disorders, anxiety, neurotic and dysthymic disorders), diabetes mellitus and diabetic ketoacidosis, melanoma, myocardial infarction, coronary thrombosis, sudden cardiac arrest, heart conduction disease, hemoglobinopathy and diarrheal disease.
- **Drug interactions**: 82 interactions were identified. Those graded Moderate include epinephrine (systemic, ophthalmic and topical), morphine (including liposomal), dronabinol, opium, nabilone, metoclopramide and iron. Interactions with unknown severity include pantoprazole, omeprazole, lansoprazole, doxycycline, metformin, atropine, lactulose, prednisone, simvastatin and potassium chloride.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction for PLA2G6-associated neurodegeneration is supported by model output only (L5). There are no trials or literature, and the mechanism could at most justify symptomatic parkinsonian benefit.

<!-- review:begin nz-lic-20261031-entacapone-1 -->

> **Review correction (2026-10-31)**: Originally stated: "There are no trials or literature, and the mechanism could at most justify symptomatic parkinsonian benefit. In addition, the only New Zealand authorization is cancelled, and package insert safety data are missing." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-entacapone-1 -->

**To proceed, the following is needed:**
- Mechanism of action data from DrugBank
- Medsafe package insert warnings and contraindications (a blocking gap for safety screening)
- Case reports or preclinical data for entacapone in PLA2G6-related dystonia-parkinsonism
- Clarification of whether a supply route exists in New Zealand
- If a nearby indication is prioritised, a focused review of juvenile parkinsonism or Lewy body dementia, which have more plausible rationales

<!-- review:begin nz-lic-20261106-entacapone-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the cancelled licence status and whether a supply route exists in New Zealand" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-entacapone-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "In addition, the only New Zealand authorization is cancelled, and package insert safety data are missing" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "the cancelled licence status and" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: entacapone prescribing information, Rising Pharma Holdings, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ee02a04a-4b42-4cfa-8d9d-b1459c0ee9fd) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: entacapone prescribing information, Rising Pharma Holdings, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ee02a04a-4b42-4cfa-8d9d-b1459c0ee9fd) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Entacapone Viatris added as a quotation | Added a sourced section | [Entacapone Viatris — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/e/EntacaponeViatrisTab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

