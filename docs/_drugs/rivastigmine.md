---
layout: default
title: Rivastigmine
parent: Model Prediction Only (L5)
nav_order: 410
evidence_level: L5
indication_count: 1
last_modified_at: 2026-11-24
monitor_inn: "RIVASTIGMINE"
predicted_indications: ["glaucoma"]
description: "Rivastigmine: predicted new indication Glaucoma (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Rivastigmine
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **1** 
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

## Rivastigmine: Glaucoma
{: .text-alpha }

## One-Sentence Summary

Rivastigmine is a cholinesterase inhibitor originally used to treat Alzheimer disease and related neurodegenerative conditions.
The TxGNN model predicts it may be effective for **glaucoma**, but there are currently **no registered clinical trials** and only **3 publications** (one rabbit study, two reviews), so the prediction rests mainly on computational and preclinical support.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Glaucoma |
| TxGNN Prediction Score | 0.9927 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for rivastigmine: "Although the precise mechanism of action of rivastigmine is unknown, it is thought to exert its therapeutic effect by enhancing cholinergic function. This is accomplished by increasing the concentration of acetylcholine through reversible inhibition of its hydrolysis by cholinesterase." ([DailyMed: rivastigmine tartrate prescribing information, American Health Packaging](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=52781229-ee82-43f9-a113-4419a611978d), label version 2025-11-11; accessed 2026-11-19.) Based on its drug class, rivastigmine is a carbamate-type inhibitor of acetylcholinesterase and butyrylcholinesterase. By slowing the breakdown of acetylcholine, it raises cholinergic activity. In Alzheimer disease this supports neurotransmission in the brain.

The same mechanism may apply to the eye. Increased cholinergic tone at the ciliary muscle and trabecular meshwork may improve aqueous humour outflow and lower intraocular pressure (IOP), the main modifiable risk factor in glaucoma. This is analogous to miotic agents such as pilocarpine and physostigmine. A rabbit study found that topical rivastigmine lowered IOP in normotensive animals, and a 2024 systems genetics and modelling review of cholinergic agents for IOP reduction offers indirect support.

The very high TxGNN score is a computational prediction, not clinical evidence. The link between Alzheimer disease and glaucoma is mechanistic (cholinesterase inhibition), not a shared disease pathway, and the mechanism here is inferred from the drug class.

## Clinical Trial Evidence

Currently no related clinical trials registered.

<!-- review:begin nz-lic-20261106-rivastigmine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Both licences are cancelled, and no approved indication text is recorded for them." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-rivastigmine-1 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [10673128](https://pubmed.ncbi.nlm.nih.gov/10673128/) | 2000 | Preclinical (rabbit study) | J Ocul Pharmacol Ther | Topical rivastigmine, a selective acetylcholinesterase inhibitor, lowered intraocular pressure in normotensive rabbits |
| [39130374](https://pubmed.ncbi.nlm.nih.gov/39130374/) | 2024 | Review / computational systems genetics | Front Mol Biosci | Examines cholinergic agents for IOP reduction via muscarinic receptors in the trabecular meshwork; notes that systemic cholinergic side effects limit existing agents |
| [27967267](https://pubmed.ncbi.nlm.nih.gov/27967267/) | 2017 | Review | Expert Opin Ther Pat | Patent review of acetylcholinesterase inhibitors and reactivators; mentions that mild AChE inhibition has therapeutic relevance in Alzheimer disease, myasthenia gravis and glaucoma |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2611570 | Rivastigmine Patch BNM 5 | Rivastigmine | Patch 4.6 mg per 24 hour | Yes |
| 2611589 | Rivastigmine Patch BNM 10 | Rivastigmine | Patch 9.5 mg per 24 hour | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-rivastigmine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for rivastigmine (listed in the United States as rivastigmine tartrate). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Rivastigmine is rapidly and completely absorbed. Peak plasma concentrations are reached in approximately 1 hour." |
| Distribution | "Rivastigmine is weakly bound to plasma proteins (approximately 40%) over the therapeutic range. It readily crosses the blood-brain barrier, reaching CSF peak concentrations in 1.4 to 2.6 hours." |
| Metabolism | "Rivastigmine is rapidly and extensively metabolized, primarily via cholinesterase-mediated hydrolysis to the decarbamylated metabolite. Based on evidence from in vitro and animal studies, the major cytochrome P450 isozymes are minimally involved in rivastigmine metabolism." |
| Elimination | "The major pathway of elimination is via the kidneys. Following administration of 14 C-rivastigmine to 6 healthy volunteers, total recovery of radioactivity over 120 hours was 97% in urine and 0.4% in feces." |

Source: [DailyMed: rivastigmine tartrate prescribing information, Major Pharmaceuticals](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=39aadc39-0f4f-44f7-88de-83a0ea2ac332), label version 2026-11-23; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-rivastigmine-1 -->

<!-- review:begin nz-lsmpc-20261225-rivastigmine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Rivastigmine Patch BNM 5, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Treatment of patients with mild to moderately severe dementia of the Alzheimer’s type (also termed probable Alzheimer’s disease or Alzheimer’s disease)

Source: [Rivastigmine Patch BNM 5 — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/r/rivastigminepatchBNM.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2611570; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-rivastigmine-1 -->

## Safety Considerations

- **Contraindication signals (knowledge graph, not label text)**: The knowledge graph links rivastigmine to the following conditions as contraindications:
  - Cardiac: sick sinus syndrome (including familial), atrioventricular block, heart conduction disease, sudden cardiac arrest
  - Respiratory: asthma (including intrinsic and allergic forms), chronic obstructive pulmonary disease
  - Gastrointestinal and urinary: active peptic ulcer disease, diarrhoeal disease, urinary tract obstruction
  - Neurological: epilepsy, Parkinson disease and parkinsonian disorders, basal ganglia disease, focal hand dystonia, blepharospasm
  - Other: anorexia nervosa
- **Drug Interactions**: 100 interactions were identified. Examples:
  - **Major**: bupropion
  - **Moderate**: anticholinergics (atropine, hyoscyamine, glycopyrronium, dicyclomine, trospium, clidinium, mepenzolate), H2 blockers (famotidine, ranitidine, cimetidine), loperamide, metronidazole, clarithromycin, levofloxacin, and the antiemetics dolasetron and palonosetron
- **Ocular use considerations (from the mechanistic analysis)**: Miosis, ocular surface irritation, and systemic cholinergic effects such as bradycardia and gastrointestinal effects if the drug is absorbed.

Package insert warnings and contraindications were not available for this report; please refer to the package insert.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The glaucoma prediction is supported only by a high model score, one rabbit study and two reviews, with no clinical trials.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe
- Detailed mechanism of action data from DrugBank
- Further preclinical work on ocular formulations, including tolerability and systemic absorption, followed by early-phase human studies
- Assessment of the cardiac, respiratory and other contraindication signals for any ocular route
- A regulatory pathway for a new ocular formulation

<!-- review:begin nz-lic-20261106-rivastigmine-2 -->

> **Review correction (2026-11-06)**: Originally stated: "A regulatory pathway for a new ocular formulation, since the existing licences are for patches and are cancelled" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-rivastigmine-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Both licences are cancelled, and no approved indication text is recorded for them" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "since the existing licences are for patches and are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available for this drug" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: rivastigmine tartrate prescribing information, American Health Packaging](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=52781229-ee82-43f9-a113-4419a611978d) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: rivastigmine tartrate prescribing information, Major Pharmaceuticals](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=39aadc39-0f4f-44f7-88de-83a0ea2ac332) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Rivastigmine Patch BNM 5 added as a quotation | Added a sourced section | [Rivastigmine Patch BNM 5 — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/r/rivastigminepatchBNM.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

