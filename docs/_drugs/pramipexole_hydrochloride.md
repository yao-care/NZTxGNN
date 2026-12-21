---
layout: default
title: Pramipexole Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 441
evidence_level: L5
indication_count: 10
drugbank_id: DB00413
monitor_inn: "Pramipexole"
predicted_indications: ["attention deficit-hyperactivity disorder", "faciodigitogenital syndrome", "attention deficit hyperactivity disorder, inattentive type", "specific developmental disorder", "chondromyxoid fibroma", "polymicrogyria, perisylvian, with cerebellar hypoplasia and arthrogryposis", "congenital disorder of glycosylation with defective fucosylation", "retinal dystrophy with or without extraocular anomalies", "schizophrenia", "atypical glycine encephalopathy"]
last_modified_at: 2026-12-22
description: "Pramipexole Hydrochloride: predicted new indication Attention deficit-hyperactivity disorder (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Pramipexole Hydrochloride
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

## Pramipexole Hydrochloride: Attention deficit-hyperactivity disorder
{: .text-alpha }

## One-Sentence Summary

Pramipexole hydrochloride is a dopamine D2/D3 receptor agonist that is currently marketed in New Zealand.
The TxGNN model predicts it may be useful for **注意力不足過動症 (attention deficit-hyperactivity disorder)**, with a score of 0.9999.
However, **no clinical trials** and no ADHD-specific studies were found in the data compiled for this report, so the evidence is essentially model prediction only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Attention deficit-hyperactivity disorder |
| TxGNN Prediction Score | 1.0000 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Number of Authorizations | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for pramipexole hydrochloride: "Pramipexole is a non-ergot dopamine agonist with high relative in vitro specificity and full intrinsic activity at the D 2 subfamily of dopamine receptors, binding with higher affinity to D 3 than to D 2 or D 4 receptor subtypes. Parkinson’s Disease The precise mechanism of action of pramipexole as a treatment for Parkinson's disease is unknown, although it is believed to be related to its ability to stimulate dopamine receptors in the striatum." ([DailyMed: pramipexole dihydrochloride prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=29b639e3-25a5-4c2f-b4ea-a119db79fe0c), label version 2026-09-09; accessed 2026-12-21.) Pramipexole is generally known as a dopamine agonist that acts on D2 and D3 receptors, and dopamine dysregulation is thought to play a role in ADHD. This gives a plausible but indirect rationale.

The link is only theoretical. The retrieved literature contains no trial of pramipexole in ADHD. One case report describes remission of chronic low back pain and oral dysesthesia in a patient with ADHD, treated with atomoxetine plus pramipexole. The other papers concern restless legs syndrome, Tourette's syndrome, receptor pharmacology, or unrelated topics. Because no cited study directly tests pramipexole for ADHD, the evidence level is L5.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

None of these papers tests pramipexole for ADHD itself. They are listed for context only.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [22407510](https://pubmed.ncbi.nlm.nih.gov/22407510/) | 2012 | RCT (Tourette's syndrome; indirect) | Movement Disorders | Multicenter placebo-controlled trial of pramipexole in Tourette's syndrome, based on the idea that dopamine agonists may normalize dopamine hypersensitivity |
| [37342213](https://pubmed.ncbi.nlm.nih.gov/37342213/) | 2023 | Case report | Frontiers in Pain Research | Remission of chronic low back pain and oral dysesthesia in a patient with comorbid ADHD, treated with atomoxetine and pramipexole |
| [34182128](https://pubmed.ncbi.nlm.nih.gov/34182128/) | 2021 | Preclinical | Pharmacological Research | Study of receptor heteromers between α2A adrenoceptors and dopamine D4 receptor variants, relevant to impulsive-control disorders such as ADHD |
| [18656214](https://pubmed.ncbi.nlm.nih.gov/18656214/) | 2008 | Review | Revue Neurologique | Review of restless legs syndrome |
| [19412489](https://pubmed.ncbi.nlm.nih.gov/19412489/) | 2006 | Review | Neuropsychiatric Disease and Treatment | Review of pramipexole for restless legs syndrome |
| [24992083](https://pubmed.ncbi.nlm.nih.gov/24992083/) | 2014 | Clinical study (indirect) | Clinical Neuropharmacology | Piribedil, a different drug, compared with pramipexole and ropinirole on vigilance in Parkinson disease |
| [38649244](https://pubmed.ncbi.nlm.nih.gov/38649244/) | 2024 | Case report | BMJ Case Reports | Hypokalaemia from excessive cola drinks in a patient who also took pramipexole; unrelated to ADHD treatment |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2450534 | Ramipex | Pramipexole hydrochloride | Tab 0.25 mg | Yes |
| 2450542 | Ramipex | Pramipexole hydrochloride | Tab 1 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The high TxGNN score is not backed by any ADHD-specific trial or study. The only supporting material is a plausible dopaminergic rationale and a single case report, so the evidence level is L5.

**To proceed, the following is needed:**
- Detailed mechanism of action data
- The New Zealand package insert, including warnings and contraindications
- Controlled clinical studies of pramipexole in ADHD, or at least well-designed pilot studies
- A safety review for use in ADHD populations, including children if relevant

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: pramipexole dihydrochloride prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=29b639e3-25a5-4c2f-b4ea-a119db79fe0c) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

