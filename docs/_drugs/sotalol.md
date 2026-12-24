---
layout: default
title: Sotalol
parent: Model Prediction Only (L5)
nav_order: 428
evidence_level: L5
indication_count: 6
last_modified_at: 2026-11-24
monitor_inn: "SOTALOL"
predicted_indications: ["sick sinus syndrome 2, autosomal dominant", "Wildervanck syndrome", "sarcoglycanopathy", "stroke disorder", "manic bipolar affective disorder", "macrocephaly, dysmorphic facies, and psychomotor retardation"]
description: "Sotalol: predicted new indication Sick sinus syndrome 2, autosomal dominant (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Sotalol
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **6** 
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

## Sotalol: Sick sinus syndrome 2, autosomal dominant
{: .text-alpha }

## One-Sentence Summary

Sotalol is a beta-blocker with class III antiarrhythmic activity, originally used to treat atrial fibrillation.
The TxGNN model predicts it may be effective for **sick sinus syndrome 2, autosomal dominant**, but **no clinical trials and no publications** support this prediction, and the mechanism points toward potential harm rather than benefit.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Sick sinus syndrome 2, autosomal dominant |
| TxGNN Prediction Score | 0.9976 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for sotalol: "Sotalol has both beta-adrenoreceptor blocking (Vaughan Williams Class II) and cardiac action potential duration prolongation (Vaughan Williams Class III) antiarrhythmic properties. The two isomers of sotalol have similar Class III antiarrhythmic effects, while the l-isomer is responsible for virtually all of the beta-blocking activity." ([DailyMed: Betapace (sotalol hydrochloride) prescribing information, Legacy Pharma USA, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a6a7702f-36c9-45db-b640-453dc324baee), label version 2024-12-16; accessed 2026-11-19.) From general pharmacology, sotalol combines beta-adrenergic blockade with potassium channel blockade (class III activity). It is used for rhythm control in atrial fibrillation, where it slows sinus rate and atrioventricular conduction.

Sick sinus syndrome 2 is linked to loss of function of the HCN4 channel, which causes sinus bradycardia. Because sotalol slows the sinus rate and AV conduction, it would be expected to worsen sinus node dysfunction rather than treat it. The knowledge graph itself lists sick sinus syndrome and atrioventricular block as contraindications for sotalol.

The high TxGNN score (0.9976) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence; it is most likely not a sign of therapeutic potential.

Other predictions were also reviewed, and none has solid support:
- **Stroke disorder** (score 0.9944, L4): Sotalol's link is only indirect, via rhythm control in AF. Stroke prevention in AF relies on anticoagulation, not rhythm control.
- **Manic bipolar affective disorder** (0.9943, L4): The only literature concerns QT-prolongation interaction risks with antipsychotics, not efficacy.
- **Wildervanck syndrome, sarcoglycanopathy, macrocephaly/dysmorphic facies/psychomotor retardation, obsolete susceptibility to ischemic stroke** (L5): Prediction only, with no plausible mechanistic link or any supporting studies.

---

## Clinical Trial Evidence

Currently no related clinical trials are registered for the top predicted indication (sick sinus syndrome 2, autosomal dominant).

For reference, one trial was retrieved for the lower-ranked prediction of stroke disorder, and it does not test stroke outcomes:

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00007605](https://clinicaltrials.gov/study/NCT00007605) | Phase 3 | Completed | 706 | CSP #399: amiodarone and sotalol for maintaining sinus rhythm in atrial fibrillation. It supports the original AF indication, and is only indirectly relevant to stroke. |

---

<!-- review:begin nz-ct-20261224-sotalol-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name sotalol and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| stroke disorder | [NCT00007605](https://clinicaltrials.gov/study/NCT00007605) | Phase 3 | Completed | 706 | 1998-04 | 2003-12 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 1 record matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-sotalol-1 -->

## Literature Evidence

Currently no related literature is available for the top predicted indication.

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2127911 | Mylan | Sotalol | Tab 160 mg | Yes |
| 2127903 | Mylan | Sotalol | Tab 80 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-sotalol-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for sotalol (listed in the United States as sotalol hydrochloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "In healthy subjects, the oral bioavailability of sotalol is >90%. After oral administration, peak plasma concentrations are reached in 2.5 to 4 hours, and steady-state plasma concentrations are attained within 2-3 days (i.e., after 5-6 doses when administered twice daily)." |
| Distribution | "With oral dosing, distribution occurs to a central (plasma) and to a peripheral compartment, with a mean elimination half-life of 12 hours. Dosing every 12 hours results in trough plasma concentrations which are approximately one-half of those at peak." |
| Metabolism | "Sotalol is not metabolized and is not expected to inhibit or induce any CYP 450 enzymes." |
| Excretion | "Excretion is predominantly via the kidney through glomerular filtration and to a small degree by tubular secretion in the unchanged form." |

Source: [DailyMed: sotalol hydrochloride prescribing information, ALTATHERA Pharmaceuticals, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ff3061ab-d930-4318-a5be-684e38be229e), label version 2025-07-31; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-sotalol-1 -->

## Safety Considerations

Package insert warnings and contraindications were not available in the data compiled for this report. The following comes from the knowledge graph and interaction database.

- **Contraindications (knowledge graph, not label text)**: Long QT syndrome (including familial), torsades de pointes, asthma (intrinsic and allergic), bronchial disease, potassium deficiency, diabetes mellitus, diabetic ketoacidosis, hypotension, impaired renal function, atrioventricular block, sick sinus syndrome (including familial), and anaphylaxis.
- **Drug Interactions**: 100 interactions were identified. Major-level examples include **epinephrine**, **clarithromycin**, **picosulfuric acid**, and **polyethylene glycol (3350 with electrolytes)**. Many others are moderate, such as famotidine, bupropion, morphine, atropine, cimetidine, canagliflozin, and dapagliflozin.
- **Other concerns from the literature**: Sotalol carries proarrhythmic risk (QT prolongation, torsades de pointes) and requires renal dose adjustment. Beta-blockade can augment the torsadogenic action of QT-prolonging drugs such as antipsychotics.

Notably, the predicted indication (sick sinus syndrome) is itself on sotalol's contraindication list.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a model score alone (L5). No trials or publications support it, and sotalol's pharmacology would be expected to worsen sinus node dysfunction. Sick sinus syndrome is also a listed contraindication. None of the other predicted indications has direct supporting evidence.

**To proceed, the following is needed:**
- Package insert warnings and contraindications (from the Medsafe documents)
- Mechanism of action data from DrugBank
- Preclinical or clinical evidence that sotalol benefits, or at least does not harm, patients with HCN4-related sick sinus syndrome
- Clarification of regulatory pathway

<!-- review:begin nz-lic-20261106-sotalol-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of regulatory pathway, since 2 of 2 New Zealand licences are valid" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-sotalol-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "since 2 of 2 New Zealand licences are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available from the compiled data" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Betapace (sotalol hydrochloride) prescribing information, Legacy Pharma USA, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a6a7702f-36c9-45db-b640-453dc324baee) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: sotalol hydrochloride prescribing information, ALTATHERA Pharmaceuticals, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ff3061ab-d930-4318-a5be-684e38be229e) |
| 2026-12-24 | Registered trials for the predicted indications listed (1 record), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

