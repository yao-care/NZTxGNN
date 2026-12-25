---
layout: default
title: Epinephrine
parent: Model Prediction Only (L5)
nav_order: 180
evidence_level: L5
indication_count: 3
last_modified_at: 2026-11-24
monitor_inn: "Epinephrine"
predicted_indications: ["obstructive lung disease", "Rienhoff syndrome", "respiratory malformation"]
description: "Epinephrine: predicted new indication Obstructive lung disease (evidence level L5). In New Zealand: 6 Pharmac Schedule items"
---

# Epinephrine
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

## Epinephrine: Obstructive lung disease
{: .text-alpha }

## One-Sentence Summary

Epinephrine is an adrenergic agonist originally used for asthma, bronchitis, emphysema, bronchiectasis, anaphylaxis, hypotensive disorders and open-angle glaucoma.
The TxGNN model predicts it may be effective for **obstructive lung disease**, though this is largely an extension of its existing respiratory uses rather than a true new indication.
Supporting this are **15 registered clinical trials** (4 completed Phase 3 trials among them) and **20 publications**.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Obstructive lung disease |
| TxGNN Prediction Score | 0.9971 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (6 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 6 |
| Recommended Decision | Proceed with Guardrails |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for epinephrine: "Epinephrine acts on both alpha and beta-adrenergic receptors. Through its action on alpha-adrenergic receptors, epinephrine lessens the vasodilation and increased vascular permeability that occurs during anaphylaxis, which can lead to loss of intravascular fluid volume and hypotension." ([DailyMed: Auvi-Q (epinephrine) prescribing information, Sportpharm LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5f40988b-8365-4f7b-84d1-b88e053725cf), label version 2026-09-18; accessed 2026-11-19.) Based on general pharmacology, epinephrine is a non-selective adrenergic agonist. Beta-2 receptor activation relaxes bronchial smooth muscle and produces bronchodilation, while alpha-1 activity reduces mucosal oedema through vasoconstriction.

Obstructive lung disease covers asthma and chronic obstructive pulmonary disease. Asthma, bronchitis, emphysema and bronchiectasis are already among epinephrine's known indications, so this prediction mostly reflects the existing label rather than a new therapeutic direction. The mechanism fits well with the airway narrowing and oedema seen in these conditions.

Other predictions in this analysis are weaker:
- **Respiratory malformation** (score 0.9956, evidence level L3): epinephrine would not correct structural defects. The one related trial concerns transient tachypnoea of the newborn, a functional condition. This is best treated as a research question.
- **Rienhoff syndrome** (score 0.9957, evidence level L5): no trials, no literature and no mechanistic rationale. Recommendation: Hold.

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT01357642](https://clinicaltrials.gov/study/NCT01357642) | Phase 3 | Completed | 373 | 12-week efficacy and safety of epinephrine HFA inhalation aerosol vs placebo and Primatene Mist in adolescents and adults with asthma |
| [NCT01476904](https://clinicaltrials.gov/study/NCT01476904) | Phase 3 | Completed | 208 | 3-month double-blind safety extension of epinephrine inhalation vs placebo in asthma |
| [NCT01460511](https://clinicaltrials.gov/study/NCT01460511) | Phase 3 | Completed | 70 | 4-week placebo-controlled study of epinephrine inhalation aerosol (E004) in children aged 4-11 with asthma |
| [NCT01737905](https://clinicaltrials.gov/study/NCT01737905) | Phase 3 | Completed | 28 | Single-dose crossover study of E004 in children with asthma |
| [NCT01705964](https://clinicaltrials.gov/study/NCT01705964) | Phase 4 | Completed | 49 | Intramuscular epinephrine as an add-on to inhaled beta-2 agonists in severe paediatric asthma exacerbation |
| [NCT01834820](https://clinicaltrials.gov/study/NCT01834820) | Phase 4 | Completed | 120 | Epinephrine, dexamethasone and hypertonic saline in bronchiolitis (combination therapy) |
| [NCT00817466](https://clinicaltrials.gov/study/NCT00817466) | Phase 4 | Unknown | 500 | Comparison of inhalation treatments in infants with acute bronchiolitis |
| [NCT00114478](https://clinicaltrials.gov/study/NCT00114478) | Not applicable | Unknown | 600 | Epinephrine vs albuterol in bronchiolitis |
| [NCT04207840](https://clinicaltrials.gov/study/NCT04207840) | Phase 4 | Completed | 28 | Systemic exposure of Primatene Mist vs intramuscular epinephrine and ProAir in healthy adults (pharmacokinetics) |
| [NCT01255709](https://clinicaltrials.gov/study/NCT01255709) | Phase 2 | Completed | 24 | Pharmacokinetics of epinephrine HFA inhaler in healthy volunteers |

<!-- review:begin nz-ct-20261224-epinephrine-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name epinephrine and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| obstructive lung disease | [NCT01834820](https://clinicaltrials.gov/study/NCT01834820) | Phase 4 | Completed | 120 | 2013-01 | 2015-06 |
| obstructive lung disease | [NCT01705964](https://clinicaltrials.gov/study/NCT01705964) | Phase 4 | Completed | 49 | 2013-06 | 2018-04-30 |
| obstructive lung disease | [NCT04207840](https://clinicaltrials.gov/study/NCT04207840) | Phase 4 | Completed | 28 | 2019-12-09 | 2019-12-23 |
| obstructive lung disease | [NCT01357642](https://clinicaltrials.gov/study/NCT01357642) | Phase 3 | Completed | 373 | 2011-07 | 2011-12 |
| obstructive lung disease | [NCT01476904](https://clinicaltrials.gov/study/NCT01476904) | Phase 3 | Completed | 208 | 2011-11 | 2012-07 |
| obstructive lung disease | [NCT01460511](https://clinicaltrials.gov/study/NCT01460511) | Phase 3 | Completed | 70 | 2011-10 | 2012-07 |
| obstructive lung disease | [NCT02585531](https://clinicaltrials.gov/study/NCT02585531) | Phase 2 | Unknown | 100 | 2015-11 | 2017-04 |
| obstructive lung disease | [NCT01255709](https://clinicaltrials.gov/study/NCT01255709) | Phase 2 | Completed | 24 | 2010-12 | 2011-01 |
| obstructive lung disease | [NCT01188577](https://clinicaltrials.gov/study/NCT01188577) | Phase 1/2 | Completed | 23 | 2010-08 | 2011-01 |
| obstructive lung disease | [NCT01737892](https://clinicaltrials.gov/study/NCT01737892) | Phase 1/2 | Terminated | 21 | 2012-11 | 2012-11 |
| obstructive lung disease | [NCT00114478](https://clinicaltrials.gov/study/NCT00114478) | Not applicable | Unknown | 600 | 2003-11 | 2006-05 |
| obstructive lung disease | [NCT00622817](https://clinicaltrials.gov/study/NCT00622817) | Not applicable | Completed | 65 | 2004-10 | 2005-03 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 12 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-epinephrine-1 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [35093318](https://pubmed.ncbi.nlm.nih.gov/35093318/) | 2022 | RCT | The Journal of Pediatrics | Corticosteroids plus nebulised epinephrine vs standard care for duration of positive pressure support in children with bronchiolitis in intensive care |
| [33893229](https://pubmed.ncbi.nlm.nih.gov/33893229/) | 2021 | Network meta-analysis | Pediatrics | Comparative efficacy of bronchiolitis interventions in acute care |
| [21678340](https://pubmed.ncbi.nlm.nih.gov/21678340/) | 2011 | Systematic review | Cochrane Database Syst Rev | Epinephrine for bronchiolitis |
| [14974006](https://pubmed.ncbi.nlm.nih.gov/14974006/) | 2004 | Systematic review | Cochrane Database Syst Rev | Earlier Cochrane review of epinephrine for bronchiolitis |
| [35953216](https://pubmed.ncbi.nlm.nih.gov/35953216/) | 2022 | Review | Emerg Med Clin North Am | Evaluation and management of asthma and COPD exacerbations in the emergency department |
| [30488718](https://pubmed.ncbi.nlm.nih.gov/30488718/) | 2019 | Review | Expert Rev Respir Med | Role of racemic epinephrine, corticosteroids, hypertonic saline and high-flow oxygen in paediatric bronchiolitis |
| [23393929](https://pubmed.ncbi.nlm.nih.gov/23393929/) | 2012 | Review | Duodecim | Bronchiolitis overview; racemic epinephrine inhalation used when required |
| [20876171](https://pubmed.ncbi.nlm.nih.gov/20876171/) | 2010 | Cost-effectiveness analysis | Pediatrics | Cost-effectiveness of epinephrine and dexamethasone in bronchiolitis |
| [11940264](https://pubmed.ncbi.nlm.nih.gov/11940264/) | 2002 | Review | Critical Care | Clinical review of severe asthma |
| [30856157](https://pubmed.ncbi.nlm.nih.gov/30856157/) | 2019 | News item | Med Lett Drugs Ther | Return of over-the-counter Primatene Mist |

## New Zealand Market Information

<!-- review:begin nz-lic-20261106-epinephrine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "A sixth licence (223972, Epipen, Inj 0.3 mg per 0.3 ml auto-injector) is also cancelled. All six licences are injectable forms; no inhaled epinephrine product is licensed in New Zealand." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-epinephrine-1 -->

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 208191 | Epipen Jr | Adrenaline | Inj 0.15 mg per 0.3 ml auto-injector | Yes |
| 223972 | Epipen | Adrenaline | Inj 0.3 mg per 0.3 ml auto-injector | Yes |
| 2309823 | Aspen Adrenaline | Adrenaline | Inj 1 in 1,000, 1 ml ampoule | Yes |
| 603341 | DBL Adrenaline | Adrenaline | Inj 1 in 1,000, 1 ml ampoule | Yes |
| 2390949 | Aspen Adrenaline | Adrenaline | Inj 1 in 10,000, 10 ml ampoule | Yes |
| 534196 | DBL Adrenaline | Adrenaline | Inj 1 in 10,000, 10 ml ampoule | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-epinephrine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for epinephrine. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "When administered parenterally or intraocularly, epinephrine has a rapid onset and short duration of action. Following intravenous injection, epinephrine is rapidly cleared from the plasma with an effective half-life of &lt; 5 min. A pharmacokinetic steady state following continuous intravenous infusion is achieved within 10-15 min. In patients with septic shock, epinephrine displays dose-proportional pharmacokinetics in the infusion dose range of 0.03 to 1.7 mcg/kg/min." |

Source: [DailyMed: epinephrine prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=386519ba-7a44-4edd-9eb1-748419b7a71b), label version 2026-07-06; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-epinephrine-1 -->

<!-- review:begin nz-lsmpc-20261225-epinephrine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for EpiPen Jr, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> For the emergency treatment of anaphylaxis (acute severe allergic reactions) due to insect stings or bites, foods, drugs or other allergens.

Source: [EpiPen Jr — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/e/EpiPenJnrinj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 208191; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-epinephrine-1 -->

## Safety Considerations

**Contraindications flagged in the knowledge graph** (drug-disease associations, not package insert text): hypertension, cardiovascular and heart disease, coronary artery disease, myocardial infarction, atrial fibrillation, heart conduction disease, sudden cardiac arrest, hyperthyroidism, diabetes mellitus and diabetic ketoacidosis, liver and kidney disease or failure, epilepsy, angle-closure glaucoma, benign prostatic hyperplasia, respiratory failure, myasthenia gravis and other neuromuscular junction disease, gallbladder disease, potassium deficiency, hemoglobinopathy, butyrylcholinesterase deficiency, and pyoureter.

**Drug interactions:** 100 interactions were identified. Those shown include:
- **Major:** amitriptyline, amoxapine
- **Moderate:** beta-blockers (acebutolol, atenolol, betaxolol), other beta-agonists (formoterol, salbutamol, arformoterol), stimulants (methylphenidate, amphetamine, atomoxetine, benzphetamine), antidiabetic drugs (acarbose, acetohexamide, albiglutide, alogliptin), and antipsychotics (amisulpride, aripiprazole, asenapine)

Please refer to the package insert for official warnings and contraindications.

## Conclusion and Next Steps

**Decision: Proceed with Guardrails**

**Rationale:**
- Several completed Phase 3 trials of inhaled epinephrine in asthma support the obstructive lung disease prediction, but this largely mirrors existing indications.

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (currently missing; a blocking gap for safety screening)
- Mechanism of action data from DrugBank
- Clarification of the regulatory route for an inhaled epinephrine product in New Zealand
- A cardiovascular and drug-interaction risk management plan, particularly for patients on beta-blockers or tricyclic antidepressants

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "A sixth licence (223972, Epipen, Inj 0.3 mg per 0.3 ml auto-injector) is also cancelled. All six licences are injectable forms; no inhaled e" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the source data" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Auvi-Q (epinephrine) prescribing information, Sportpharm LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5f40988b-8365-4f7b-84d1-b88e053725cf) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: epinephrine prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=386519ba-7a44-4edd-9eb1-748419b7a71b) |
| 2026-12-24 | Registered trials for the predicted indications listed (12 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for EpiPen Jr added as a quotation | Added a sourced section | [EpiPen Jr — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/e/EpiPenJnrinj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

