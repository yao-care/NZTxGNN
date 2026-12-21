---
layout: default
title: Ipratropium Bromide
parent: Model Prediction Only (L5)
nav_order: 282
evidence_level: L5
indication_count: 9
drugbank_id: DB00332
monitor_inn: "Ipratropium"
predicted_indications: ["nasal cavity disease", "pharyngitis", "acute laryngopharyngitis", "respiratory malformation", "papillary conjunctivitis", "Rienhoff syndrome", "tracheal disease", "anaphylaxis", "food-dependent exercise-induced anaphylaxis"]
last_modified_at: 2026-12-22
description: "Ipratropium Bromide: predicted new indication Nasal cavity disease (evidence level L5). In New Zealand: 9 Pharmac Schedule items"
---

# Ipratropium Bromide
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

## Ipratropium Bromide: Nasal cavity disease
{: .text-alpha }

## One-Sentence Summary

Ipratropium bromide is an inhaled and intranasal anticholinergic (muscarinic antagonist) medicine.
The TxGNN model predicts it may be useful for **nasal cavity disease**,
but the data compiled for this report contain **no registered clinical trials** and only **2 publications** that touch on this direction indirectly.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Nasal cavity disease |
| TxGNN Prediction Score | 0.9986 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (9 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 9 |
| Number of Authorizations | 9 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for ipratropium bromide: "Ipratropium bromide is an anticholinergic (parasympatholytic) agent which, based on animal studies, appears to inhibit vagally-mediated reflexes by antagonizing the action of acetylcholine, the transmitter agent released at the neuromuscular junctions in the lung. Anticholinergics prevent the increases in intracellular concentration of Ca++ which is caused by interaction of acetylcholine with the muscarinic receptors on bronchial smooth muscle." ([DailyMed: Atrovent Hfa (ipratropium bromide) prescribing information, Boehringer Ingelheim Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=170e98ef-5560-4068-be7d-e649068eb884), label version 2025-11-05; accessed 2026-12-21.) Ipratropium is known as a muscarinic antagonist. Blocking cholinergic signalling in the nasal mucosa should reduce glandular secretion and runny nose, which is biologically plausible for rhinitis and other nasal conditions.

The supporting literature is only indirect. One paper is a preclinical study of a new hydrogel delivery system for ipratropium in allergic rhinitis. The other is a review of intranasal therapies in Parkinson's disease, which does not address nasal disease itself. Neither study directly tests ipratropium as a treatment for the predicted disease "nasal cavity disease" as a whole. For this reason the evidence level is set at L5 (model prediction, with no study directly addressing this disease).

A systematic review and meta-analysis of intranasal anticholinergics in chronic rhinitis (PMID 35838014) was retrieved under a different prediction (pharyngitis). It is the most relevant item for nasal disease and would be the natural starting point for a formal evidence review.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [39047643](https://pubmed.ncbi.nlm.nih.gov/39047643/) | 2024 | Preclinical (delivery system) | Colloids and Surfaces B: Biointerfaces | A reactive-oxygen-species-responsive hydrogel was developed as a new delivery strategy for ipratropium bromide in allergic rhinitis, aiming to inhibit MUC5AC and reduce the need for frequent nasal spraying and mucosal irritation |
| [42524014](https://pubmed.ncbi.nlm.nih.gov/42524014/) | 2026 | Review | Advanced Pharmaceutical Bulletin | Review of intranasal delivery in Parkinson's disease; not specific to ipratropium or nasal disease |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2145782 | Atrovent | Ipratropium bromide | Aerosol inhaler, 20 mcg per dose CFC-free | Yes |
| 2372908 | Univent | Ipratropium bromide | Aqueous nasal spray, 0.03% | Yes |
| 2154307 | Univent | Ipratropium bromide | Nebuliser soln, 250 mcg per ml, 2 ml ampoule | Yes |
| 2643154 | Accord | Ipratropium bromide | Nebuliser soln, 250 mcg per ml, 2 ml ampoule | Yes |
| 2724863 | Ipratropium Viatris | Ipratropium bromide | Nebuliser soln, 250 mcg per ml, 2 ml ampoule | Yes |
| 2349337 | Duolin HFA | Salbutamol with ipratropium bromide | Aerosol inhaler, 100 mcg with ipratropium bromide… | Yes |
| 2039281 | Duolin | Salbutamol with ipratropium bromide | Nebuliser soln, 2.5 mg with ipratropium bromide 0… | Yes |
| 2729512 | Combiprasal | Salbutamol with ipratropium bromide | Nebuliser soln, 2.5 mg with ipratropium bromide 0… | Yes |
| 2719959 | Cipla | Salbutamol with ipratropium bromide | Nebuliser soln, 2.5 mg with ipratropium bromide 0… | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high and the anticholinergic mechanism is plausible for nasal secretions. However, no clinical trial and no publication directly studying this disease are available, so the evidence rests on the model prediction alone.

**To proceed, the following is needed:**
- A formal evidence review of intranasal anticholinergics in rhinitis, starting with the 2023 systematic review and meta-analysis (PMID 35838014)
- Clarification of which specific nasal conditions are meant by "nasal cavity disease"
- Mechanism-of-action data and package insert warnings and contraindications from Medsafe
- A safety review of nasal irritation and anticholinergic effects for any new nasal use

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism-of-action data are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Atrovent Hfa (ipratropium bromide) prescribing information, Boehringer Ingelheim Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=170e98ef-5560-4068-be7d-e649068eb884) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

