---
layout: default
title: Oxybutynin
parent: Model Prediction Only (L5)
nav_order: 343
evidence_level: L5
indication_count: 3
last_modified_at: 2026-11-24
monitor_inn: "OXYBUTYNIN"
predicted_indications: ["restless legs syndrome", "gastroduodenitis", "peptic ulcer disease"]
description: "Oxybutynin: predicted new indication Restless legs syndrome (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Oxybutynin
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **3** 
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

## Oxybutynin: Restless legs syndrome
{: .text-alpha }

## One-Sentence Summary

Oxybutynin is an antimuscarinic, antispasmodic drug originally used to treat overactive bladder and neurogenic bladder.
The TxGNN model predicts it may be effective for **restless legs syndrome**, but this is a computational prediction only, with **0 clinical trials** and **0 publications** currently supporting it.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Restless legs syndrome |
| TxGNN Prediction Score | 0.9974 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for oxybutynin: "Oxybutynin relaxes bladder smooth muscle. Oxybutynin chloride exerts a direct antispasmodic effect on smooth muscle and inhibits the muscarinic action of acetylcholine on smooth muscle. No blocking effects occur at skeletal neuromuscular junctions or autonomic ganglia (antinicotinic effects)." ([DailyMed: Oxybutynin Chloride Extended Release (oxybutynin chloride) prescribing information, PD-Rx Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b5653b7e-1e3b-4da3-b3a2-33318f448c67), label version 2026-11-11; accessed 2026-11-19.) Based on known information, oxybutynin is a muscarinic antagonist with musculotropic antispasmodic activity. Its efficacy in bladder overactivity is established, but the link to restless legs syndrome (RLS) is unclear.

RLS is mainly associated with dopaminergic dysfunction and brain iron deficiency, which are not obviously related to muscarinic blockade. Anticholinergic drugs may also worsen sleep quality and cognition. The very high TxGNN score therefore cannot be mechanistically verified from the data compiled for this report.

Two other predictions were also reviewed:
- **Gastroduodenitis** (score 0.9962): no trials or literature. Reduced gastric motility and secretion offers a theoretical rationale, but anticholinergics can worsen reflux.
- **Peptic ulcer disease** (score 0.9931): evidence level L4, with only weak, dated literature (see below).

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

No literature is available for restless legs syndrome. The only literature is for the third-ranked prediction, peptic ulcer disease:

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [14173506](https://pubmed.ncbi.nlm.nih.gov/14173506/) | 1964 | Clinical evaluation (older, likely uncontrolled) | Current Therapeutic Research | Clinical evaluation of oxybutynin chloride in gastrointestinal disease; no abstract available |
| [4380481](https://pubmed.ncbi.nlm.nih.gov/4380481/) | 1965 | Pharmacology/Review | Archives Internationales de Pharmacodynamie et de Therapie | Describes oxybutynin as a musculotropic antispasmodic with moderate anticholinergic action |
| [2360335](https://pubmed.ncbi.nlm.nih.gov/2360335/) | 1990 | Case report (adverse event) | DICP: The Annals of Pharmacotherapy | Case of oxybutynin-induced reflux esophagitis, likely from reduced lower esophageal sphincter tone; a safety signal against upper GI use |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2627167 | Alchemy Oxybutynin | Oxybutynin | Tab 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-oxybutynin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for oxybutynin (listed in the United States as oxybutynin chloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Following the first dose of Oxybutynin chloride extended-release tablets, oxybutynin plasma concentrations rise for 4 to 6 hours; thereafter steady concentrations are maintained for up to 24 hours, minimizing fluctuations between peak and trough concentrations associated with oxybutynin." |
| Distribution | "Oxybutynin is widely distributed in body tissues following systemic absorption. The volume of distribution is 193 L after intravenous administration of 5 mg oxybutynin chloride." |
| Metabolism | "Oxybutynin is metabolized primarily by the cytochrome P450 enzyme systems, particularly CYP3A4 found mostly in the liver and gut wall. Its metabolic products include phenylcyclohexylglycolic acid, which is pharmacologically inactive, and desethyloxybutynin, which is pharmacologically active." |
| Excretion | "Oxybutynin is extensively metabolized by the liver, with less than 0.1% of the administered dose excreted unchanged in the urine. Also, less than 0.1% of the administered dose is excreted as the metabolite desethyloxybutynin." |

Source: [DailyMed: Oxybutynin Chloride Extended Release (oxybutynin chloride) prescribing information, American Health Packaging](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0c71bdfb-01db-49ac-a8e9-0037df0d24af), label version 2026-06-24; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-oxybutynin-1 -->

## Safety Considerations

- **Contraindications suggested by the knowledge graph** (not label text), main groups:
  - Obstructive and gastrointestinal: paralytic ileus, intestinal obstruction, toxic megacolon, bladder neck obstruction, benign prostatic hyperplasia, ulcerative colitis and inflammatory bowel disease, gastroesophageal reflux disease, esophagitis, hiatus hernia
  - Eye and neuromuscular: angle-closure glaucoma, myasthenia gravis
  - Cardiovascular and endocrine: hypertension, coronary artery disease, heart conduction disease, hyperthyroidism
  - Organ function: kidney disease, liver disease
- **Drug Interactions** (100 recorded; examples shown):
  - Major: potassium chloride, potassium citrate
  - Moderate: other anticholinergics (atropine, hyoscyamine, glycopyrronium, dicyclomine, trospium, propantheline), opioids (morphine, opium, loperamide), metoclopramide, aprepitant, eluxadoline, pramlintide
- **Literature signal**: oxybutynin-induced reflux esophagitis (1990 case report), relevant to the gastroduodenitis and peptic ulcer predictions.

Please refer to the package insert for official warnings, as label-based safety data were not available.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The predictions rest on model scores alone (L5 for restless legs syndrome and gastroduodenitis, L4 for peptic ulcer disease), with no trials and no supporting modern literature.

<!-- review:begin nz-lic-20261031-oxybutynin-1 -->

> **Review correction (2026-10-31)**: Originally stated: "The predictions rest on model scores alone (L5 for restless legs syndrome and gastroduodenitis, L4 for peptic ulcer disease), with no trials and no supporting modern literature. The mechanistic link is weak or unverifiable, there is a documented reflux safety signal for upper GI use, and the only New Zealand licence is cancelled." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-oxybutynin-1 -->

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (a blocking gap for safety screening)
- Mechanism of action data from DrugBank
- A literature search for anticholinergic or antimuscarinic effects in restless legs syndrome, including sleep-related adverse effects
- Route and formulation compatibility assessment

<!-- review:begin nz-lic-20261031-oxybutynin-2 -->

> **Review correction (2026-10-31)**: Originally stated: "A literature search for anticholinergic or antimuscarinic effects in restless legs syndrome, including sleep-related adverse effects / Confirmation of current regulatory and supply status in New Zealand, since the only licence is cancelled" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-oxybutynin-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "The mechanistic link is weak or unverifiable, there is a documented reflux safety signal for upper GI use, and the only New Zealand licence " | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-10-31 | Removed: "Confirmation of current regulatory and supply status in New Zealand, since the only licence is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Oxybutynin Chloride Extended Release (oxybutynin chloride) prescribing information, PD-Rx Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b5653b7e-1e3b-4da3-b3a2-33318f448c67) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Oxybutynin Chloride Extended Release (oxybutynin chloride) prescribing information, American Health Packaging](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0c71bdfb-01db-49ac-a8e9-0037df0d24af) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

