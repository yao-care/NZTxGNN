---
layout: default
title: Flecainide Acetate
parent: Model Prediction Only (L5)
nav_order: 233
evidence_level: L5
indication_count: 9
drugbank_id: DB01195
monitor_inn: "Flecainide"
predicted_indications: ["stroke disorder", "sick sinus syndrome 2, autosomal dominant", "ABri amyloidosis", "sarcoglycanopathy", "Wildervanck syndrome", "macrocephaly, dysmorphic facies, and psychomotor retardation", "duodenal obstruction", "cerebrovascular disorder", "nephrogenic syndrome of inappropriate antidiuresis"]
last_modified_at: 2026-12-22
description: "Flecainide Acetate: predicted new indication Stroke disorder (evidence level L5). In New Zealand: 4 Pharmac Schedule items"
---

# Flecainide Acetate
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

## Flecainide Acetate: Stroke disorder
{: .text-alpha }

## One-Sentence Summary

Flecainide acetate is a class IC sodium channel blocker used to control heart rhythm.
The TxGNN model predicts it may be relevant to **stroke disorder**, but the support is indirect: **1 clinical trial** (a Phase 3 study whose endpoint is atrial arrhythmia, not stroke) and a set of atrial fibrillation publications.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Stroke disorder |
| TxGNN Prediction Score | 0.9991 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (4 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 4 |
| Number of Authorizations | 4 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for flecainide acetate: "Flecainide has local anesthetic activity and belongs to the membrane stabilizing (Class 1) group of antiarrhythmic agents; it has electrophysiologic effects characteristic of the IC class of antiarrhythmics. Electrophysiology In man, flecainide produces a dose-related decrease in intracardiac conduction in all parts of the heart with the greatest effect on the His-Purkinje system (H-V conduction)." ([DailyMed: flecainide acetate prescribing information, Amneal Pharmaceuticals of New York LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ee9595d5-08a1-4529-9215-ddc3c7f929c4), label version 2026-06-11; accessed 2026-12-21.) From general pharmacology, flecainide blocks cardiac sodium channels and slows conduction, which is how it suppresses atrial arrhythmias such as atrial fibrillation (AF).

Stroke is not a direct target of this drug. The plausible link runs through the heart: AF and other atrial tachyarrhythmias are recognized stroke risk factors, so keeping the rhythm stable could in theory reduce cardioembolic events. The high TxGNN score most likely reflects how closely AF and stroke sit together in the model's network. It is not clinical evidence that flecainide prevents or treats stroke.

A safety point matters here: flecainide is contraindicated in structural heart disease and after myocardial infarction (CAST trial), which is relevant to many people with ischaemic cerebrovascular disease.

Evidence level is L5 under the reporting rules. The one trial and the literature address atrial arrhythmia and AF rhythm control, not stroke itself, so no cited study directly examines this disease.

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT05213104](https://clinicaltrials.gov/study/NCT05213104) | Phase 3 | Active, not recruiting | 186 | Flecainide to lower atrial arrhythmia or tachycardia after patent foramen ovale (PFO) closure in patients with a cryptogenic-stroke background. The primary endpoint is arrhythmia, not stroke. No results posted yet. |

## Literature Evidence

None of the publications below tests flecainide for stroke. They cover AF management and rhythm control, where stroke appears as a related risk.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [25820938](https://pubmed.ncbi.nlm.nih.gov/25820938/) | 2015 | Systematic review | Cochrane Database Syst Rev | Antiarrhythmics for maintaining sinus rhythm after AF cardioversion; effect on mortality and other outcomes examined |
| [31483500](https://pubmed.ncbi.nlm.nih.gov/31483500/) | 2019 | Systematic review | Cochrane Database Syst Rev | Update of the review on antiarrhythmics after AF cardioversion |
| [38828867](https://pubmed.ncbi.nlm.nih.gov/38828867/) | 2024 | Network meta-analysis | Cochrane Database Syst Rev | Electrical versus drug cardioversion for AF, flutter or atrial tachycardia |
| [38702961](https://pubmed.ncbi.nlm.nih.gov/38702961/) | 2024 | Secondary analysis of RCT | Europace | Safety and efficacy of long-term sodium channel blocker (flecainide, propafenone) therapy for early rhythm control in EAST-AFNET 4 |
| [41152878](https://pubmed.ncbi.nlm.nih.gov/41152878/) | 2025 | Cohort | BMC Med | DOACs combined with interacting antiarrhythmics and risk of stroke and bleeding in non-valvular AF |
| [41954064](https://pubmed.ncbi.nlm.nih.gov/41954064/) | 2026 | Cohort/observational | J Am Heart Assoc | Long-term outcomes of class 1C antiarrhythmics in AF compared with rate control |
| [8729366](https://pubmed.ncbi.nlm.nih.gov/8729366/) | 1995 | Electrophysiological study | Arch Mal Coeur Vaiss | Intravenous flecainide and atrial arrhythmia induction in 38 patients with unexplained ischaemic cerebrovascular events |
| [35114252](https://pubmed.ncbi.nlm.nih.gov/35114252/) | 2022 | Preclinical | J Mol Cell Cardiol | Atrial-selective sodium channel properties that increase flecainide effectiveness |
| [25430048](https://pubmed.ncbi.nlm.nih.gov/25430048/) | 2014 | Review | BMJ Clin Evid | Acute-onset AF; notes increased risk of stroke and heart failure |
| [39077579](https://pubmed.ncbi.nlm.nih.gov/39077579/) | 2023 | Review | Rev Cardiovasc Med | Managing AF in pregnancy, including thromboembolic risk and antiarrhythmic use |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2567113 | Flecainide Controlled Release Teva | Flecainide acetate | Cap long-acting 100 mg | Yes |
| 2567121 | Flecainide Controlled Release Teva | Flecainide acetate | Cap long-acting 200 mg | Yes |
| 2447363 | Tambocor | Flecainide acetate | Inj 10 mg per ml, 15 ml ampoule | Yes |
| 2567695 | Flecainide BNM | Flecainide acetate | Tab 50 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

- **Key points from the compiled data:** Flecainide is generally unsuitable in structural heart disease and after myocardial infarction (CAST trial). It carries proarrhythmia risk and can unmask a Brugada pattern, as seen in an overdose case report (PMID 27884575).
- **Drug interactions:** No interaction records were found in the compiled data.

Please refer to the package insert for full safety information; label warnings and contraindications were not available for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The only trial measures atrial arrhythmia after PFO closure, and the literature concerns AF rhythm control. Nothing directly shows that flecainide helps stroke. The high score reflects network proximity rather than clinical evidence, and the drug's contraindications in structural and ischaemic heart disease raise a safety concern for this population.

**To proceed, the following is needed:**
- Results from NCT05213104, and any trial that measures stroke or cerebrovascular events directly
- Package insert warnings and contraindications from Medsafe
- Mechanism-of-action data
- A safety assessment for patients with ischaemic cerebrovascular or structural heart disease

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism-of-action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: flecainide acetate prescribing information, Amneal Pharmaceuticals of New York LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ee9595d5-08a1-4529-9215-ddc3c7f929c4) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

