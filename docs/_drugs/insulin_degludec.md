---
layout: default
title: Insulin Degludec
parent: Model Prediction Only (L5)
nav_order: 236
evidence_level: L5
indication_count: 5
last_modified_at: 2026-11-24
monitor_inn: "insulin degludec"
predicted_indications: ["autoimmune oophoritis", "opsismodysplasia", "thiamine-responsive dysfunction syndrome", "classic stiff person syndrome", "focal stiff limb syndrome"]
description: "Insulin Degludec: predicted new indication Autoimmune oophoritis (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Insulin Degludec
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **5** 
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

## Insulin Degludec: Autoimmune oophoritis
{: .text-alpha }

## One-Sentence Summary

Insulin degludec (in the Pharmac Schedule data compiled for this report, as the degludec/insulin aspart 70/30 co-formulation, Ryzodeg) is an ultra-long-acting insulin analogue originally used for diabetes mellitus and diabetic ketoacidosis.
This is essentially an established, on-label use of the drug rather than true repurposing.

<!-- review:begin nz-lic-20261106-insulin_degludec-1 -->

> **Review correction (2026-11-06)**: Originally stated: "This is essentially an established, on-label use of the drug rather than true repurposing, and the only New Zealand authorization on record is cancelled." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-insulin_degludec-1 -->

<!-- review:begin nz-lic-20261201s-insulin_degludec-1 -->

> **Review correction (2026-12-01)**: Originally stated: "(supplied in New Zealand as the degludec/insulin aspart 70/30 co-formulation, Ryzodeg)" Removed fixed Schedule counts or status (review 2026-12-01): they change with the weekly Pharmac Schedule data. The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261201s-insulin_degludec-1 -->

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Autoimmune oophoritis |
| TxGNN Prediction Score | 0.9923 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Proceed with Guardrails |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for insulin degludec: "The primary activity of insulin, including TRESIBA, is regulation of glucose metabolism. Insulin and its analogs lower blood glucose by stimulating peripheral glucose uptake, especially by skeletal muscle and fat, and by inhibiting hepatic glucose production." ([DailyMed: Tresiba (insulin degludec) prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e8ccd2f4-6ba9-4839-87f8-4742dc9b1c17), label version 2024-02-22; accessed 2026-11-20.) Based on known pharmacology, insulin degludec is a basal insulin analogue that binds the insulin receptor and lowers blood glucose. It has a flat, long-lasting profile, and the Ryzodeg product combines it with rapid-acting insulin aspart in a 70/30 ratio.

Type 1 diabetes is a state of absolute insulin deficiency, so insulin replacement is the cornerstone of treatment. The relationship between the original indication (diabetes mellitus) and the predicted one (type 1 diabetes) is therefore direct: type 1 diabetes is a subtype of diabetes mellitus. The very high TxGNN score agrees with this established use.

The other five predicted indications (autoimmune oophoritis, opsismodysplasia, thiamine-responsive dysfunction syndrome, classic stiff person syndrome and focal stiff limb syndrome) have no clinical trials or publications. They are computational predictions only, probably reflecting network proximity to diabetes biology (for example, shared anti-GAD autoimmunity in stiff person syndrome). They are not supported by any demonstrated mechanism and are on Hold.

---

## Clinical Trial Evidence

The compiled data contain 40 trials in type 1 diabetes. The 10 most relevant are listed below, prioritising completed Phase 3 trials and trials with direct degludec evidence.

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT05463744](https://clinicaltrials.gov/study/NCT05463744) | Phase 3 | Completed | 692 | Once-weekly efsitora alfa vs insulin degludec in T1D on multiple daily injections (comparator to be verified against the registry record) |
| [NCT02034513](https://clinicaltrials.gov/study/NCT02034513) | Phase 3 | Completed | 501 | SWITCH 1: degludec vs glargine, both with aspart, double-blind crossover in T1D |
| [NCT00978627](https://clinicaltrials.gov/study/NCT00978627) | Phase 3 | Completed | 548 | Degludec/aspart once daily plus aspart vs detemir plus aspart in T1D (BOOST T1) |
| [NCT01835431](https://clinicaltrials.gov/study/NCT01835431) | Phase 3 | Completed | 362 | Degludec/aspart vs detemir, each with mealtime aspart, in children and adolescents with T1D |
| [NCT01569841](https://clinicaltrials.gov/study/NCT01569841) | Phase 3 | Completed | 24 | Degludec vs glargine on glycaemic control using continuous glucose monitoring in T1D |
| [NCT02500706](https://clinicaltrials.gov/study/NCT02500706) | Phase 3 | Completed | 1108 | Faster-acting aspart vs NovoRapid, both with degludec, in adults with T1D (degludec as background basal) |
| [NCT02670915](https://clinicaltrials.gov/study/NCT02670915) | Phase 3 | Completed | 834 | Faster-acting aspart vs NovoRapid, both with degludec, in children and adolescents with T1D (degludec as background basal) |
| [NCT00612040](https://clinicaltrials.gov/study/NCT00612040) | Phase 2 | Completed | 178 | Two degludec formulations vs glargine, each with aspart, 16-week treat-to-target in T1D |
| [NCT04075513](https://clinicaltrials.gov/study/NCT04075513) | Phase 4 | Completed | 343 | Glargine 300 U/ml vs degludec 100 U/ml on glucose in target range and variability (CGM) in T1D |
| [NCT03838783](https://clinicaltrials.gov/study/NCT03838783) | Phase 4 | Unknown | 30 | Degludec with continuous subcutaneous insulin infusion during exercise in T1D |

Several additional Phase 1 pharmacodynamic studies and real-world surveillance studies (for example NCT02392117, n=1262) also support the safety and pharmacology of degludec and degludec/aspart in T1D.

---

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [37863084](https://pubmed.ncbi.nlm.nih.gov/37863084/) | 2023 | RCT | Lancet | ONWARDS 6: once-weekly icodec vs once-daily degludec in adults with T1D (phase 3a, treat-to-target) |
| [39270686](https://pubmed.ncbi.nlm.nih.gov/39270686/) | 2024 | RCT | Lancet | QWINT-5: once-weekly efsitora vs once-daily degludec in adults with T1D (non-inferiority) |
| [36623517](https://pubmed.ncbi.nlm.nih.gov/36623517/) | 2023 | RCT | Lancet Diabetes Endocrinol | EXPECT: degludec vs detemir, both with aspart, in pregnant women with T1D |
| [36763996](https://pubmed.ncbi.nlm.nih.gov/36763996/) | 2022 | Systematic review/Meta-analysis | Clin Ther | Efficacy and tolerability of degludec vs other long-acting basal analogues in T1D and T2D |
| [33662147](https://pubmed.ncbi.nlm.nih.gov/33662147/) | 2021 | Systematic review (Cochrane) | Cochrane Database Syst Rev | (Ultra-)long-acting insulin analogues for people with T1D |
| [40627908](https://pubmed.ncbi.nlm.nih.gov/40627908/) | 2025 | Systematic review/Meta-analysis | J Diabetes Complications | Efsitora vs degludec in T1D and T2D |
| [29477399](https://pubmed.ncbi.nlm.nih.gov/29477399/) | 2018 | Network meta-analysis | Value Health | Relative efficacy and safety of basal insulin regimens in adults with T1D |
| [40903851](https://pubmed.ncbi.nlm.nih.gov/40903851/) | 2025 | Clinical study (RCT) | Diabetes Obes Metab | Early degludec plus intravenous insulin infusion vs infusion alone in diabetic ketoacidosis |
| [35147781](https://pubmed.ncbi.nlm.nih.gov/35147781/) | 2022 | Real-world cohort | Acta Diabetol | Pregnancy outcomes in women with T1D using degludec |
| [30789066](https://pubmed.ncbi.nlm.nih.gov/30789066/) | 2019 | Review | Expert Opin Drug Metab Toxicol | Potential role of the degludec/aspart 70/30 premix in T1D |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2704471 | Ryzodeg 70/30 Penfill | Insulin degludec with insulin aspart | Inj degludec 70 u with insulin aspart 30 u, 100 u… | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-insulin_degludec-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for insulin degludec. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "In patients with type 1 diabetes, after 8 days of once daily subcutaneous dosing with 0.4 units/kg of Insulin Degludec, maximum degludec concentrations of 4472 pmol/L were attained at a median of 9 hours (t max ). After the first dose of Insulin Degludec, median onset of appearance was around one hour." |
| Distribution | "The affinity of insulin degludec to serum albumin corresponds to a plasma protein binding of >99% in human plasma. The results of the in vitro protein binding studies demonstrate that there is no clinically relevant interaction between insulin degludec and other protein bound drugs." |
| Elimination | "The half-life after subcutaneous administration is determined primarily by the rate of absorption from the subcutaneous tissue. On average, the half-life at steady state is approximately 25 hours independent of dose." |

Source: [DailyMed: insulin degludec prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=7a4bd8e5-7af4-4573-97c2-9945faf6a7dd), label version 2024-06-03; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-insulin_degludec-1 -->

## Safety Considerations

- **Drug Interactions**: 351 interactions were recorded. Most of those listed are Moderate, and a few are Minor. Moderate interactions include:
  - Other antidiabetic agents: metformin, pioglitazone, alogliptin and albiglutide (additive glucose lowering).
  - Sympathomimetics and beta-agonists: epinephrine, salbutamol, formoterol, phenylephrine and pseudoephedrine.
  - Beta-blocker: acebutolol.
  - Corticosteroids: hydrocortisone.
  - Hormonal agents: estradiol, levonorgestrel and norethisterone.
  - Others: hydrochlorothiazide, doxycycline, alpelisib and ethanol.
  - Topical corticosteroids (hydrocortisone, alclometasone) are Minor.

Please refer to the package insert for warnings and contraindications. Package insert information was not available for this report.

---

## Conclusion and Next Steps

**Decision: Proceed with Guardrails**

**Rationale:**
Multiple completed Phase 3 randomised trials and several systematic reviews support insulin degludec in type 1 diabetes, so the evidence level is L1. However, this is an established use rather than new repurposing. Safety label information and mechanism of action data are also missing.

<!-- review:begin nz-lic-20261106-insulin_degludec-2 -->

> **Review correction (2026-11-06)**: Originally stated: "However, this is an established use rather than new repurposing, and the only New Zealand authorization for the Ryzodeg product is cancelled." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-insulin_degludec-2 -->

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (a blocking gap for safety screening)
- Mechanism of action data, for example from DrugBank
- Confirmation of the current New Zealand regulatory pathway
- Verification of the comparator in NCT05463744 against the registry record
- A glucose-monitoring and hypoglycaemia plan, with attention to the moderate interactions listed above

<!-- review:begin nz-lic-20261106-insulin_degludec-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Confirmation of the current New Zealand regulatory pathway, since the Ryzodeg licence is cancelled" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-insulin_degludec-3 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "and the only New Zealand authorization on record is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "and the only New Zealand authorization for the Ryzodeg product is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "since the Ryzodeg licence is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Detailed mechanism of action data is not currently available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Tresiba (insulin degludec) prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e8ccd2f4-6ba9-4839-87f8-4742dc9b1c17) |
| 2026-12-01 | "supplied in New Zealand as … Ryzodeg" → in the Pharmac Schedule data, as … Ryzodeg | Corrected | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: insulin degludec prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=7a4bd8e5-7af4-4573-97c2-9945faf6a7dd) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

