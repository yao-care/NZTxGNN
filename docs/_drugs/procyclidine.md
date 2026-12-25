---
layout: default
title: Procyclidine
parent: Model Prediction Only (L5)
nav_order: 387
drugbank_id: DB00387
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "Procyclidine"
predicted_indications: ["Rasmussen subacute encephalitis", "myelitis", "PLA2G6-associated neurodegeneration", "attention deficit-hyperactivity disorder", "faciodigitogenital syndrome", "transaldolase deficiency", "progressive supranuclear palsy-corticobasal syndrome", "paralysis agitans, juvenile, of Hunt", "polymicrogyria, perisylvian, with cerebellar hypoplasia and arthrogryposis", "fructose-1,6-bisphosphatase deficiency"]
description: "Procyclidine: predicted new indication Rasmussen subacute encephalitis (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Procyclidine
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

## Procyclidine: Rasmussen subacute encephalitis
{: .text-alpha }

## One-Sentence Summary

Procyclidine is a centrally acting anticholinergic (muscarinic antagonist) originally used for Parkinson disease and related parkinsonian and dystonic movement disorders.
The TxGNN model predicts it may be effective for **Rasmussen subacute encephalitis**,
but there are currently **0 clinical trials** and **0 publications** supporting this prediction, so it rests on the model score alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Rasmussen subacute encephalitis |
| TxGNN Prediction Score | 0.9974 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of procyclidine as: Muscarinic acetylcholine receptor M1 antagonist ([ChEMBL CHEMBL1761 (procyclidine hydrochloride): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1761), CC BY-SA 3.0; accessed 2026-12-01.) Based on known information, procyclidine is a centrally acting muscarinic antagonist. Its efficacy in parkinsonism and dystonia is established, but it has no documented mechanistic link to Rasmussen encephalitis.

Rasmussen encephalitis is an immune-mediated, T-cell-driven neuroinflammatory disease. It causes unilateral cortical atrophy and refractory focal seizures. Anticholinergic action is not expected to modify this immune pathology. The very high TxGNN score (0.9974) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

Other top-ranked predictions were also reviewed. Most (for example myelitis, ADHD and several metabolic or developmental syndromes) have no plausible mechanistic link.
- **PLA2G6-associated neurodegeneration** is the most biologically plausible for symptomatic use, because dystonia and parkinsonism overlap with procyclidine's original uses.
- **Progressive supranuclear palsy-corticobasal syndrome** shares basal ganglia features, but anticholinergics have uncertain value there and carry cognitive risks in older patients.
- **Juvenile parkinsonism (paralysis agitans, juvenile, of Hunt)** largely overlaps with the existing indication rather than being true repurposing.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 264962 | Kemadrin | Procyclidine hydrochloride | Tab 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-procyclidine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Kemadrin, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> KEMADRIN is indicated for the treatment of all forms of Parkinson's disease:
> idiopathic (paralysis agitans), postencephalitic and arteriosclerotic.

Source: [Kemadrin — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/k/Kemadrintab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 264962; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-procyclidine-1 -->

## Safety Considerations

- **Contraindications flagged in the knowledge graph** (drug-disease links, not label text). They fall into these groups:
  - Eye: angle-closure (closed-angle) glaucoma
  - Gastrointestinal: gastric ulcer, ulcerative colitis, inflammatory bowel disease, achalasia and megaesophagus, pyloric stenosis, hiatus hernia, paralytic ileus, intestinal obstruction, toxic megacolon, familial visceral myopathy
  - Urinary: benign prostatic hyperplasia, bladder neck obstruction, pyoureter
  - Neuromuscular: myasthenia gravis and neuromuscular junction disease
  - Cardiovascular and endocrine: hypertension, coronary artery disease, hyperthyroidism (Graves disease, thyrotoxicosis)
  - Organ disease: kidney, liver and gallbladder disease
- **Drug Interactions**: 70 interactions were identified in total. Main ones:
  - **Major**: potassium chloride and potassium citrate
  - **Moderate**: other anticholinergics (atropine, hyoscyamine, glycopyrronium, dicyclomine, trospium, clidinium, mepenzolate, methscopolamine), opioids and related agents (morphine, opium, loperamide, eluxadoline), cannabinoids (dronabinol, nabilone), metoclopramide and pramlintide

Please refer to the package insert for label warnings, as these were not available for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests only on a model score, with no clinical trials, no literature and no plausible mechanistic link to the immune-driven pathology of Rasmussen encephalitis.

<!-- review:begin nz-lic-20261106-procyclidine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "The prediction rests only on a model score, with no clinical trials, no literature and no plausible mechanistic link to the immune-driven pathology of Rasmussen encephalitis. The New Zealand licence is also cancelled, so there is no currently marketed product." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-procyclidine-1 -->

**To proceed, the following is needed:**
- Mechanism of action data and a mechanistic rationale linking muscarinic blockade to the predicted indication
- Package insert warnings and contraindications (a blocking gap for safety screening)
- Any preclinical or clinical evidence for Rasmussen encephalitis
- Consideration of PLA2G6-associated neurodegeneration as a more plausible symptomatic research question
- Clarification of the availability of an anticholinergic product in New Zealand

<!-- review:begin nz-lic-20261106-procyclidine-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the availability of an anticholinergic product in New Zealand, given the cancelled licence" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-procyclidine-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "The New Zealand licence is also cancelled, so there is no currently marketed product" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "given the cancelled licence" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-01 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL1761 (procyclidine hydrochloride): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1761) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Kemadrin added as a quotation | Added a sourced section | [Kemadrin — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/k/Kemadrintab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

