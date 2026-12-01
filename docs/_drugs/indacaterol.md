---
layout: default
title: Indacaterol
parent: Model Prediction Only (L5)
nav_order: 234
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-12
monitor_inn: "INDACATEROL"
predicted_indications: ["nephrogenic syndrome of inappropriate antidiuresis", "headache disorder", "trigeminal autonomic cephalalgia", "paratenonitis", "calcific tendinitis", "hypertrichosis (disease)", "bronchial disease", "myositis", "anaphylaxis", "Ambras type hypertrichosis universalis congenita"]
description: "Indacaterol: predicted new indication Nephrogenic syndrome of inappropriate antidiuresis (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Indacaterol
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

## Indacaterol: Nephrogenic syndrome of inappropriate antidiuresis
{: .text-alpha }

## One-Sentence Summary

Indacaterol is an ultra-long-acting inhaled beta2-agonist bronchodilator, used for obstructive airway disease.
The TxGNN model predicts it may be effective for **nephrogenic syndrome of inappropriate antidiuresis (NSIAD)**,
but **no clinical trials and no publications** currently support this prediction, so it rests on the model score alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Nephrogenic syndrome of inappropriate antidiuresis |
| TxGNN Prediction Score | 0.9954 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of indacaterol as: Beta-2 adrenergic receptor agonist ([ChEMBL CHEMBL1789842 (indacaterol maleate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1789842), CC BY-SA 3.0; accessed 2026-12-01.) Based on its known drug class, indacaterol is a beta2-adrenergic agonist. It raises cAMP in airway smooth muscle, which produces sustained bronchodilation.

NSIAD is caused by gain-of-function variants in the vasopressin V2 receptor (AVPR2), a Gs/cAMP-coupled receptor. Beta2 agonism also raises cAMP, but the score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. However, raising cAMP does not correct the underlying receptor defect and could plausibly be unhelpful.

The mechanistic link is therefore weak and speculative. No supporting trials or literature were found, so this remains a computational prediction only.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2465922 | Onbrez Breezhaler | Indacaterol | Powder for inhalation 150 mcg | Yes |
| 2465930 | Onbrez Breezhaler | Indacaterol | Powder for inhalation 300 mcg | Yes |
| 2495562 | Ultibro Breezhaler | Glycopyrronium with indacaterol | Powder for Inhalation 50 mcg with indacaterol 110… | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

- **Contraindication-related conditions (from the knowledge graph, not label text)**: hypertension and hypertensive disorder, long QT syndrome (including the familial form), sudden cardiac arrest, heart conduction disease, coronary artery disease, epilepsy, hyperglycemia, diabetes mellitus, diabetic ketoacidosis, potassium deficiency disease, thyrotoxicosis, hyperthyroidism, and Graves disease.
- **Drug Interactions** (100 interactions recorded; main ones shown):
  - *Moderate*:
    - Antidiabetic agents: acarbose, alogliptin, saxagliptin, metformin, pioglitazone, canagliflozin, dapagliflozin, chlorpropamide, albiglutide
    - Epinephrine
    - Isometheptene
    - Famotidine
    - Clarithromycin
  - *Minor*:
    - Corticosteroids: hydrocortisone, dexamethasone, triamcinolone, beclomethasone, betamethasone, budesonide
    - Aprepitant

Package insert warnings and contraindications were not available for this report. Please refer to the package insert for the full safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The NSIAD prediction has a high model score but no trials, no literature, and a mechanistic link that is weak and possibly counterproductive.

**To proceed, the following is needed:**
- Detailed mechanism-of-action data and a mechanistic assessment of beta2 agonism in AVPR2 gain-of-function disease
- Preclinical or case-level evidence of any benefit in NSIAD
- Package insert warnings and contraindications, and verification of current availability and formulation in New Zealand
- A cardiovascular and metabolic safety review, given the knowledge-graph contraindication signals

**Note on other predictions:** The best-supported prediction for indacaterol is **bronchial disease** (rank 7), with 24 registered trials and 20 publications, including Phase 3 evidence (Evidence Level L1, Proceed with Guardrails). This is essentially the drug's established respiratory use rather than a new repurposing. Most of the Phase 3 evidence is for the indacaterol/glycopyrronium/mometasone combination rather than indacaterol alone.

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-01 | "Detailed mechanism-of-action data for indacaterol is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL1789842 (indacaterol maleate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1789842) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

