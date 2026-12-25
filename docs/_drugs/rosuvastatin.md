---
layout: default
title: Rosuvastatin
parent: Model Prediction Only (L5)
nav_order: 413
evidence_level: L5
indication_count: 6
last_modified_at: 2026-11-24
description: "Rosuvastatin: predicted new indication Cholesterol-ester transfer protein deficiency (evidence level L5). Approved use: Hypertriglyceridaemia, stroke, cerebrovascular disorder…"
monitor_inn: "ROSUVASTATIN"
predicted_indications: ["cholesterol-ester transfer protein deficiency", "brain stem infarction", "HIV infectious disease", "hypoalphalipoproteinemia", "neurodevelopmental disorder with ataxic gait, absent speech, and decreased cortical white matter", "ABri amyloidosis"]
---

# Rosuvastatin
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

## Rosuvastatin: From Hyperlipidaemia and Atherosclerotic Disease to Cholesterol-Ester Transfer Protein Deficiency
{: .text-alpha }

## One-Sentence Summary

Rosuvastatin is a statin originally used for lipid disorders and atherosclerotic disease, including hypertriglyceridaemia, familial hypercholesterolaemia and stroke prevention.
The TxGNN model's top-ranked prediction is **cholesterol-ester transfer protein (CETP) deficiency**, but this prediction has **no clinical trials and no publications** behind it (Evidence Level L5).
The better-supported predictions are **familial hypercholesterolaemia** (13 trials, 12 publications) and **hyperlipidaemia** (more than 35 trials, 20 publications), although both largely overlap with the drug's existing indications.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Hypertriglyceridaemia, stroke, cerebrovascular disorder, cerebral infarction, atherosclerosis, familial combined hyperlipidaemia, hyperlipoproteinaemia, homozygous familial hypercholesterolaemia (the New Zealand licence records contain no approved-indication text) |
| Predicted New Indication | Cholesterol-ester transfer protein deficiency (top-ranked prediction) |
| TxGNN Prediction Score | 0.9954 |
| Evidence Level | L5 (top prediction); L1 for familial hypercholesterolaemia and hyperlipidaemia |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (12 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 12 |
| Recommended Decision | Hold (top prediction); Proceed with Guardrails for familial hypercholesterolaemia and hyperlipidaemia |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for rosuvastatin: "CRESTOR is an inhibitor of HMG‑CoA reductase, the rate-limiting enzyme that converts 3‑hydroxy‑3‑methylglutaryl coenzyme A to mevalonate, a precursor of cholesterol." ([DailyMed: Crestor (rosuvastatin) prescribing information, AstraZeneca Pharmaceuticals LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=325a5d0e-9a72-4015-9fcd-1655fb504cee), label version 2026-09-23; accessed 2026-11-19.) Rosuvastatin is, however, a well-known statin (HMG-CoA reductase inhibitor). It reduces hepatic cholesterol synthesis and upregulates LDL receptors, which lowers LDL cholesterol.

**CETP deficiency (rank 1):** CETP deficiency raises HDL cholesterol and alters LDL metabolism, so a lipid-pathway link with rosuvastatin is plausible. However, it is generally a benign, or even potentially protective, lipid phenotype that rarely needs treatment, and no trials or literature exist. This is a model prediction only.

**Other predictions worth noting:**
- **Familial hypercholesterolaemia (rank 2) and hyperlipidaemia (rank 10):** These are mechanistically direct and well supported, but they overlap with the drug's existing indications. They are closer to established use than true repurposing.
- **HIV infection (rank 5):** Rosuvastatin would act as a cardiovascular-risk and inflammation-reducing therapy in people with HIV, not as an antiviral. Evidence is mixed.
- **Hypercholesterolaemia due to CYP7A1 deficiency, brain stem infarction, hypoalphalipoproteinaemia, hepatic lipase deficiency:** The links are weak or indirect, and the evidence is limited to mechanistic or preclinical studies, reviews and case reports.
- **Neurodevelopmental disorder with ataxic gait and ABri amyloidosis:** No plausible mechanistic link is evident.

---

## Clinical Trial Evidence

The top-ranked prediction (CETP deficiency) has no registered clinical trials. The table below covers the best-supported prediction, **familial hypercholesterolaemia (rank 2)**, showing the most relevant trials.

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00654602](https://clinicaltrials.gov/study/NCT00654602) | Phase 3 | Completed | 1500 | 48-week open-label study of rosuvastatin efficacy and safety in Type IIa/IIb dyslipidaemia, including heterozygous FH |
| [NCT02226198](https://clinicaltrials.gov/study/NCT02226198) | Phase 3 | Completed | 20 | Randomised, double-blind, placebo-controlled crossover study in children with homozygous FH |
| [NCT02434497](https://clinicaltrials.gov/study/NCT02434497) | Phase 3 | Completed | 9 | Open-label long-term extension of the paediatric homozygous FH study, assessing safety |
| [NCT01078675](https://clinicaltrials.gov/study/NCT01078675) | Phase 3 | Completed | 315 | Open-label 2-year efficacy and safety study in children and adolescents with FH |
| [NCT00355615](https://clinicaltrials.gov/study/NCT00355615) | Phase 3 | Completed | 173 | Double-blind, placebo-controlled study in children aged 10–17 with heterozygous FH, followed by 40 weeks open-label |
| [NCT00654446](https://clinicaltrials.gov/study/NCT00654446) | Phase 3 | Completed | 442 | 6-week randomised comparison of rosuvastatin and simvastatin on renal effects in dyslipidaemia, including heterozygous FH |
| [NCT06910098](https://clinicaltrials.gov/study/NCT06910098) | N/A | Completed | 195 | Dose effects of rosuvastatin on LDL, CK and AST |
| [NCT02748057](https://clinicaltrials.gov/study/NCT02748057) | Phase 3 | Completed | 135 | Long-term safety of ezetimibe plus low-dose rosuvastatin in Japanese patients with hypercholesterolaemia |
| [NCT07474649](https://clinicaltrials.gov/study/NCT07474649) | Phase 3 | Not yet recruiting | 103 | Bempedoic acid/ezetimibe/high-intensity statin on coronary plaque; rosuvastatin is a background component |

Note that NCT01709500, NCT03510884 and NCT03510715 are alirocumab trials, and NCT01890967 tests LY3015014, so they are not direct evidence for rosuvastatin.

---

<!-- review:begin nz-ct-20261224-rosuvastatin-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name rosuvastatin and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| HIV infectious disease | [NCT00673582](https://clinicaltrials.gov/study/NCT00673582) | Phase 4 | Terminated | 250 | 2008-04 | 2013-03 |
| HIV infectious disease | [NCT00117494](https://clinicaltrials.gov/study/NCT00117494) | Phase 4 | Completed | 86 | 2005-10 | 2007-06 |
| HIV infectious disease | [NCT01813357](https://clinicaltrials.gov/study/NCT01813357) | Phase 4 | Completed | 84 | 2013-07-02 | 2018-11-01 |
| HIV infectious disease | [NCT02234492](https://clinicaltrials.gov/study/NCT02234492) | Phase 4 | Completed | 35 | 2014-09 | 2018-10 |
| HIV infectious disease | [NCT03037372](https://clinicaltrials.gov/study/NCT03037372) | Phase 3 | Unknown | 320 | 2017-06-01 | 2022-12-31 |
| HIV infectious disease | [NCT06317051](https://clinicaltrials.gov/study/NCT06317051) | Phase 3 | Active Not Recruiting | 300 | 2024-12-16 | 2027-12 |
| HIV infectious disease | [NCT00986999](https://clinicaltrials.gov/study/NCT00986999) | Phase 2/3 | Terminated | 7 | 2009-09 | – |
| HIV infectious disease | [NCT01218802](https://clinicaltrials.gov/study/NCT01218802) | Phase 2 | Completed | 147 | 2011-02 | 2014-05 |
| HIV infectious disease | [NCT00184951](https://clinicaltrials.gov/study/NCT00184951) | Phase 2 | Completed | 30 | 2004-04 | 2005-07 |
| HIV infectious disease | [NCT00885495](https://clinicaltrials.gov/study/NCT00885495) | Phase 1/2 | Completed | 17 | 2009-01 | 2010-08 |
| HIV infectious disease | [NCT02841774](https://clinicaltrials.gov/study/NCT02841774) | Phase 2 | Completed | 10 | 2016-11 | 2021-06 |
| HIV infectious disease | [NCT02234882](https://clinicaltrials.gov/study/NCT02234882) | Phase 1 | Completed | 50 | 2014-09-05 | 2014-10-31 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 12 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-rosuvastatin-1 -->

## Literature Evidence

Evidence for **familial hypercholesterolaemia (rank 2)**:

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [20223367](https://pubmed.ncbi.nlm.nih.gov/20223367/) | 2010 | RCT | J Am Coll Cardiol | Efficacy and safety of rosuvastatin in children with familial hypercholesterolaemia |
| [28838366](https://pubmed.ncbi.nlm.nih.gov/28838366/) | 2017 | Cohort | J Am Coll Cardiol | Rosuvastatin efficacy in children with homozygous FH and its association with underlying genetic mutations |
| [12269853](https://pubmed.ncbi.nlm.nih.gov/12269853/) | 2002 | Review | Drugs | Rosuvastatin superior to atorvastatin, simvastatin and pravastatin in lipid improvement; low propensity for drug interactions |
| [15531000](https://pubmed.ncbi.nlm.nih.gov/15531000/) | 2004 | Review | Clin Ther | Rosuvastatin in the management of hyperlipidaemia, including homozygous FH |
| [26387811](https://pubmed.ncbi.nlm.nih.gov/26387811/) | 2016 | Pharmacokinetic study | Eur J Clin Pharmacol | Population pharmacokinetics in children with heterozygous FH |
| [40254247](https://pubmed.ncbi.nlm.nih.gov/40254247/) | 2025 | Preclinical (iPSC) | Toxicology | Lipophilic versus hydrophilic statin myotoxicity in muscle cells from FH patients |
| [20531065](https://pubmed.ncbi.nlm.nih.gov/20531065/) | 2010 | Case report | South Med J | Rosuvastatin-induced severe thrombocytopenia |
| [24849689](https://pubmed.ncbi.nlm.nih.gov/24849689/) | 2014 | Review | Consult Pharm | Statin-associated incident diabetes |

For **hyperlipidaemia (rank 10)**, key sources include the STELLAR trial ([12860216](https://pubmed.ncbi.nlm.nih.gov/12860216/), 2003, RCT, rosuvastatin versus atorvastatin, simvastatin and pravastatin across doses) and a Cochrane review of rosuvastatin's lipid-lowering efficacy ([25415541](https://pubmed.ncbi.nlm.nih.gov/25415541/), 2014).

---

## New Zealand Market Information

No approved-indication text is recorded for any of them.

<!-- review:begin nz-lic-20261106-rosuvastatin-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All eight authorisations are valid. No approved-indication text is recorded for any of them." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-rosuvastatin-1 -->

<!-- review:begin nz-lic-20261106-rosuvastatin-2 -->

> **Review correction (2026-11-06)**: Originally stated: "The remaining three authorisations (Rosuvastatin Viatris 10 mg, 20 mg and 40 mg tablets) are also cancelled." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-rosuvastatin-2 -->

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2651149 | Rosuvastatin Viatris | Rosuvastatin | Tab 10 mg | Yes |
| 2716720 | Rosuvastatin - Sandoz | Rosuvastatin | Tab 10 mg | Yes |
| 2727889 | Rosuvastatin Mylan | Rosuvastatin | Tab 10 mg | Yes |
| 2651157 | Rosuvastatin Viatris | Rosuvastatin | Tab 20 mg | Yes |
| 2716739 | Rosuvastatin - Sandoz | Rosuvastatin | Tab 20 mg | Yes |
| 2727897 | Rosuvastatin Mylan | Rosuvastatin | Tab 20 mg | Yes |
| 2651165 | Rosuvastatin Viatris | Rosuvastatin | Tab 40 mg | Yes |
| 2716747 | Rosuvastatin - Sandoz | Rosuvastatin | Tab 40 mg | Yes |
| 2727900 | Rosuvastatin Mylan | Rosuvastatin | Tab 40 mg | Yes |
| 2651130 | Rosuvastatin Viatris | Rosuvastatin | Tab 5 mg | Yes |
| 2716712 | Rosuvastatin - Sandoz | Rosuvastatin | Tab 5 mg | Yes |
| 2727870 | Rosuvastatin Mylan | Rosuvastatin | Tab 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-rosuvastatin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for rosuvastatin. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "In clinical pharmacology studies in man, peak plasma concentrations of rosuvastatin were reached 3 to 5 hours following oral dosing. Both C max and AUC increased in approximate proportion to rosuvastatin dose." |
| Distribution | "Mean volume of distribution at steady-state of rosuvastatin is approximately 134 liters. Rosuvastatin is 88% bound to plasma proteins, mostly albumin." |
| Metabolism | "Rosuvastatin is not extensively metabolized; approximately 10% of a radiolabeled dose is recovered as metabolite. The major metabolite is N-desmethyl rosuvastatin, which is formed principally by cytochrome P450 / 2C9, and in vitro studies have demonstrated that N-desmethyl rosuvastatin has approximately one-sixth to one-half the HMG-CoA reductase inhibitory activity of the parent compound." |
| Excretion | "Following oral administration, rosuvastatin and its metabolites are primarily excreted in the feces (90%). After an intravenous dose, approximately 28% of total body clearance was via the renal route, and 72% by the hepatic route." |

Source: [DailyMed: rosuvastatin prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4ba31486-c9e7-4361-b658-5464dc9ebc14), label version 2026-12-01; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-rosuvastatin-1 -->

<!-- review:begin nz-lsmpc-20261225-rosuvastatin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Rosuvastatin Viatris, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Rosuvastatin Viatris should be used as an adjunct to diet when the response to diet and exercise is inadequate.

Source: [Rosuvastatin Viatris — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/r/rosuvastatinviatristab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2651130; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-rosuvastatin-1 -->

## Safety Considerations

- **Contraindication-related conditions** (from the knowledge graph, not package insert text): liver disease, gallbladder disease, hypothyroidism, myxedema, congenital hypothyroidism, myopathy, muscular disease, skeletal muscle disease, familial periodic paralysis, substance abuse/dependence, rhabdomyolysis, nodular fasciitis, injury, proteinuria.
- **Drug Interactions:** 100 interactions are known. Examples:
  - **Major:** fenofibrate, atazanavir.
  - **Moderate:** atorvastatin, ezetimibe, bempedoic acid, amiodarone, paclitaxel, adalimumab, alpelisib, apalutamide, ethanol, zidovudine, among others.
  - **Minor:** levonorgestrel, norethisterone, desogestrel.
- **Literature-reported concerns:** rare severe thrombocytopenia (case report), a possible association with new-onset diabetes, and muscle symptoms. One RCT in men with HIV found no arterial stiffness benefit and possible cardiometabolic adverse events.
- **Antiretroviral interactions:** Phase 1 trials with darunavir/ritonavir, lopinavir/ritonavir, tipranavir/ritonavir and fostemsavir are relevant to dosing in HIV.

Package insert warnings and contraindications were not available for this report; please consult the package insert.

---

## Conclusion and Next Steps

**Decision: Hold** (for the top-ranked prediction, CETP deficiency); **Proceed with Guardrails** for familial hypercholesterolaemia and hyperlipidaemia.

**Rationale:**
- The top prediction (CETP deficiency, score 0.9954) is supported only by the model. It has no trials or publications, and the condition rarely needs treatment.
- Familial hypercholesterolaemia and hyperlipidaemia have strong evidence (Level L1: multiple completed Phase 3 trials, including paediatric RCTs), but they overlap with the drug's established uses rather than representing new repurposing. HIV-related cardiovascular risk reduction is a reasonable research question (L2), with mixed results.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe (a blocking data gap for safety screening).
- Mechanism-of-action data from DrugBank.
- Safety guardrails: myopathy and CK monitoring, renal and hepatic function checks, paediatric dosing and growth monitoring, consideration of Asian-ancestry dosing, and a review of drug interactions.
- Before any evaluation of CETP deficiency, a clinical rationale showing that treatment is needed and a mechanistic assessment.

<!-- review:begin nz-lic-20261106-rosuvastatin-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Mechanism-of-action data from DrugBank. / Verification of product availability in New Zealand (8 of 8 licences valid)." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-rosuvastatin-3 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All eight authorisations are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "The remaining three authorisations (Rosuvastatin Viatris 10 mg, 20 mg and 40 mg tablets) are also cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Verification of product availability in New Zealand (8 of 8 licences valid)" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism-of-action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Crestor (rosuvastatin) prescribing information, AstraZeneca Pharmaceuticals LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=325a5d0e-9a72-4015-9fcd-1655fb504cee) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: rosuvastatin prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4ba31486-c9e7-4361-b658-5464dc9ebc14) |
| 2026-12-24 | Registered trials for the predicted indications listed (12 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Rosuvastatin Viatris added as a quotation | Added a sourced section | [Rosuvastatin Viatris — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/r/rosuvastatinviatristab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

