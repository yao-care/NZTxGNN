---
layout: default
title: Bumetanide
parent: Model Prediction Only (L5)
nav_order: 73
evidence_level: L5
indication_count: 1
monitor_inn: "BUMETANIDE"
predicted_indications: ["acute pulmonary heart disease"]
last_modified_at: 2026-11-19
description: "Bumetanide: predicted new indication acute pulmonary heart disease (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Bumetanide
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

## Bumetanide: loop diuretic (NKCC2 inhibitor) → acute pulmonary heart disease
{: .text-alpha }

## One-Sentence Summary

Bumetanide is a loop diuretic that relieves fluid overload. The TxGNN model predicts it may be useful for **acute pulmonary heart disease**, with a score of 0.9958. No clinical trials are registered for this condition, and the **5 publications** compiled for this report address acute heart failure and diuretic therapy in general, not this disease specifically.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | acute pulmonary heart disease |
| TxGNN Prediction Score | 0.9958 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for bumetanide: "Bumetanide primarily inhibits the reabsorption of sodium and chloride in the proximal and distal tubules and in the loop of Henle. The high degree of diuresis is largely due to the unique site of action. The action on the distal tubule is independent of any inhibitory effect on carbonic anhydrase and aldosterone." ([DailyMed: Enbumyst (bumetanide) prescribing information, Corstasis USA LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d6f752c5-d2bd-4f77-9611-ca2110066d1f), label version 2026-08-27; accessed 2026-11-19.) Bumetanide is, however, a well-established loop diuretic. It inhibits the Na-K-2Cl cotransporter (NKCC2) in the thick ascending limb of the loop of Henle, producing rapid sodium and water excretion.

In acute pulmonary heart disease (acute cor pulmonale), the right ventricle is overloaded and venous congestion develops. Reducing preload and extracellular fluid volume could plausibly relieve this congestion. This shares the volume-overload pathophysiology of heart failure, for which loop diuretics are commonly used.

There is an important caution. The right ventricle in acute cor pulmonale (for example, in acute pulmonary embolism) depends on preload. Aggressive diuresis may therefore lower cardiac output and cause harm. The TxGNN score is a computational prediction and is not clinical evidence.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

None of the publications below studies acute pulmonary heart disease directly. They concern acute heart failure, heart failure presentations and loop diuretics in general.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [3304383](https://pubmed.ncbi.nlm.nih.gov/3304383/) | 1987 | Clinical haemodynamic study | Br J Clin Pharmacol | IV bumetanide in 24 patients with coronary artery disease and acute exercise-induced or chronic heart failure lowered cardiac index and pulmonary artery occluded pressure |
| [19142155](https://pubmed.ncbi.nlm.nih.gov/19142155/) | 2009 | Review | Am J Ther | Review of acute heart failure management and diuretic therapy; most patients can be managed with diuretics |
| [19843838](https://pubmed.ncbi.nlm.nih.gov/19843838/) | 2009 | Review | Ann Pharmacother | Comparison of loop diuretics' pharmacokinetics, safety, efficacy and cost, asking whether furosemide should be first line |
| [6391889](https://pubmed.ncbi.nlm.nih.gov/6391889/) | 1984 | Review | Drugs | Bumetanide is a potent loop diuretic for oedema in heart failure, hepatic and renal disease, and acute pulmonary congestion |
| [39366035](https://pubmed.ncbi.nlm.nih.gov/39366035/) | 2024 | Cohort | Am J Emerg Med | Epidemiology of heart failure presentations to US emergency departments, 2016–2023 |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 704520 | Burinex | Bumetanide | Inj 500 mcg per ml, 4 ml vial | Yes |
| 210323 | Burinex | Bumetanide | Tab 1 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-lsmpc-20261225-bumetanide-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Burinex, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Burinex® is indicated for the treatment of oedema, particularly that associated with congestive heart failure, hepatic and renal diseases including the nephrotic syndrome and acute pulmonary oedema.

Source: [Burinex — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/b/burinextab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 210323; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-bumetanide-1 -->

## Safety Considerations

- **Conditions listed as contraindications in the data compiled for this report:** liver disease, gallbladder disease, thrombocytopenia, potassium deficiency, diabetes mellitus, diabetic ketoacidosis, hyperuricaemia, hepatic coma, hepatic encephalopathy, anuria, hypercalcaemia, nephrocalcinosis, phosphorus metabolism disease, hearing disorder and auditory system disease. These do not come from label text, so confirm them against the package insert.
- **Drug Interactions:** 100 interactions were found. Those listed include moderate-level interactions with:
  - acarbose, metformin, alogliptin and albiglutide (antidiabetic agents)
  - hydrocortisone, dexamethasone, betamethasone, triamcinolone and beclomethasone (corticosteroids)
  - amphotericin B (including lipid and cholesteryl sulfate forms)
  - omeprazole, rabeprazole, bupropion, morphine, bisacodyl and acetohexamide
  
  Minor-level interactions include doxycycline and acetylsalicylic acid.
- **Haemodynamic caution:** the preload-dependent right ventricle in acute cor pulmonale may not tolerate aggressive diuresis.

Please refer to the package insert for the full warnings and contraindications.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
- No registered trial or publication directly studies bumetanide in acute pulmonary heart disease, so the evidence level is L5. The high TxGNN score is not clinical evidence, and diuresis may be harmful in a preload-dependent right ventricle.

**To proceed, the following is needed:**
- Clinical studies or case series of loop diuretics in acute cor pulmonale, including the effect on right ventricular function and cardiac output
- Package insert warnings and contraindications from Medsafe
- Mechanism-of-action data from DrugBank
- A safety plan for patients with electrolyte disturbance, renal impairment, hearing disorder or diabetes, and for those taking interacting drugs

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism-of-action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Enbumyst (bumetanide) prescribing information, Corstasis USA LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d6f752c5-d2bd-4f77-9611-ca2110066d1f) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Burinex added as a quotation | Added a sourced section | [Burinex — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/b/burinextab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

