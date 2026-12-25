---
layout: default
title: Benzatropine
parent: Model Prediction Only (L5)
nav_order: 61
drugbank_id: DB00245
evidence_level: L5
indication_count: 2
monitor_inn: "Benzatropine"
predicted_indications: ["PLA2G6-associated neurodegeneration", "attention deficit-hyperactivity disorder"]
last_modified_at: 2026-11-19
description: "Benzatropine: predicted new indication PLA2G6-associated neurodegeneration (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Benzatropine
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **2** 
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

## Benzatropine: anticholinergic (muscarinic antagonist) with dopamine reuptake inhibition → PLA2G6-associated neurodegeneration
{: .text-alpha }

## One-Sentence Summary

Benzatropine is an anticholinergic medicine that blocks muscarinic receptors and also inhibits the dopamine transporter.
The TxGNN model predicts it may be useful for **PLA2G6-associated neurodegeneration**, with a score of **0.9917**.
This is a model prediction only: **0 clinical trials** and **0 publications** were found to support it.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | PLA2G6-associated neurodegeneration |
| TxGNN Prediction Score | 0.9917 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for benzatropine: "Benztropine mesylate possesses both anticholinergic and antihistaminic effects, although only the former have been established as therapeutically significant in the management of parkinsonism. In the isolated guinea pig ileum, the anticholinergic activity of this drug is about equal to that of atropine; however, when administered orally to unanesthetized cats, it is only about half as active as atropine." ([DailyMed: benztropine mesylate prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=01688e6f-7b22-41bf-9a85-1c88d90f99b6), label version 2026-11-11; accessed 2026-11-19.) The pharmacology records list these targets:

- M1 muscarinic receptor (rat)
- M2 muscarinic receptor (rat)
- Dopamine transporter, DAT (rat)
- B0AT1 amino acid transporter (human)

This matches its known profile as a muscarinic antagonist with dopamine reuptake inhibition.

PLA2G6-associated neurodegeneration includes infantile neuroaxonal dystrophy and PLA2G6-related dystonia-parkinsonism. Some forms involve parkinsonism and dystonia. These motor features are the kind that anticholinergic drugs may ease. This could be the basis of the model's prediction.

The link is unverified, and the benefit would likely be limited to symptoms. Benzatropine would not be expected to modify the underlying disease, which involves impaired phospholipid remodelling and iron and lipid dysregulation. The score is high, but it comes from the model alone.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2580454 | Phebra | Benzatropine mesylate | Inj 1 mg per ml, 2 ml | Yes |
| 2123169 | Benztrop | Benzatropine mesylate | Tab 2 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-benzatropine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Benztrop, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> BENZTROP tablets are indicated for the treatment of all forms of Parkinsonism and the treatment of extrapyramidal reactions (except tardive dyskinesia \[see Contraindications and Warnings and Precautions\]) due to neuroleptic drugs.

Source: [Benztrop — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/b/Benztroptab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2123169; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-benzatropine-1 -->

## Safety Considerations

Package insert warnings and contraindications were not available in the data compiled for this report. Please refer to the package insert for label safety information.

- **Conditions of concern (not label text):** The compiled data flag the following conditions. Many are consistent with the known effects of anticholinergic drugs.
  - Eye, bladder and gut: open-angle, angle-closure and closed-angle glaucoma; benign prostatic hyperplasia; paralytic ileus; achalasia and megaoesophagus; hiatus hernia; ulcerative colitis and inflammatory bowel disease; *Clostridium difficile* colitis; perinatal necrotizing enterocolitis.
  - Neuromuscular: myasthenia gravis (including adult-onset) and other neuromuscular junction disease.
  - Heart and circulation: hypertension, hypotensive disorder, coronary artery disease, heart conduction disease, sudden cardiac arrest.
  - Lung: chronic obstructive pulmonary disease.
  - Other organs: kidney disease, liver disease, gallbladder disease, gastric ulcer, pyoureter.
- **Drug interactions:** The interaction query completed but returned only receptor and transporter target records. No specific drug-drug interactions were identified.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is very high (0.9917), but there are no clinical trials or publications for PLA2G6-associated neurodegeneration. The evidence level is L5 and the mechanistic link is speculative.

**To proceed, the following is needed:**
- A literature and trial search specific to PLA2G6-associated neurodegeneration, including case series on anticholinergic treatment of its dystonia or parkinsonism
- Mechanism-of-action data for benzatropine
- Package insert warnings and contraindications from Medsafe
- A safety review for the neurological and paediatric populations affected, given anticholinergic effects on cognition and the many flagged conditions

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism-of-action data for benzatropine are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: benztropine mesylate prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=01688e6f-7b22-41bf-9a85-1c88d90f99b6) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Benztrop added as a quotation | Added a sourced section | [Benztrop — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/b/Benztroptab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

