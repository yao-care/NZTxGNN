---
layout: default
title: Terbutaline
parent: Model Prediction Only (L5)
nav_order: 443
evidence_level: L5
indication_count: 2
last_modified_at: 2026-11-19
monitor_inn: "terbutaline"
predicted_indications: ["respiratory malformation", "Rienhoff syndrome"]
description: "Terbutaline: predicted new indication Respiratory malformation (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Terbutaline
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

## Terbutaline: Respiratory malformation
{: .text-alpha }

## One-Sentence Summary

Terbutaline is an inhaled β2-adrenergic agonist bronchodilator. The TxGNN model predicts it may be relevant to **respiratory malformation**, but the evidence is weak: only **1 clinical trial** (a general paediatric pharmacokinetics study) and **13 publications** were retrieved, and none directly studies treatment of this condition.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Respiratory malformation |
| TxGNN Prediction Score | 0.9952 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for terbutaline: "In vitro and in vivo pharmacologic studies have demonstrated that terbutaline exerts a preferential effect on beta 2 -adrenergic receptors. While it is recognized that beta2-adrenergic receptors are the predominant receptors in bronchial smooth muscle, data indicate that there is a population of beta2-receptors in the human heart, existing in a concentration between 10% to 50%." ([DailyMed: terbutaline sulfate prescribing information, Chartwell RX, LLC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=859267c6-3d14-4123-9b9d-4fc248f09726), label version 2025-12-10; accessed 2026-11-19.) Based on general pharmacology, terbutaline is a β2-adrenergic agonist that relaxes airway smooth muscle and produces bronchodilation. It may also enhance mucociliary clearance, as suggested by a small older study of terbutaline aerosol in chronic sinusitis.

In principle, this bronchodilator action could ease secondary airway hyperreactivity or obstructive symptoms in patients with structural airway abnormalities. However, there is no evidence that terbutaline affects the malformation itself. The high score (0.9952) most likely reflects network proximity to respiratory disease terms rather than a true therapeutic link. The retrieved literature concerns mostly asthma, bronchitis, or unrelated topics, such as fetal heart block, feline lung disease and an autism hypothesis.

A second prediction, Rienhoff syndrome (score 0.9938), has no trials or literature at all, and no plausible mechanistic link to β2-agonism can be established from the available data.

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT04278404](https://clinicaltrials.gov/study/NCT04278404) | N/A | Recruiting | 5000 | General pharmacokinetics and safety study of understudied drugs given to children. Not specific to respiratory malformation and provides no efficacy evidence for it. |

## Literature Evidence

None of the publications below studies terbutaline in respiratory malformation. The more relevant ones are listed first.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [3281307](https://pubmed.ncbi.nlm.nih.gov/3281307/) | 1988 | RCT | Thorax | Double-blind comparison of subcutaneous adrenaline and terbutaline in 20 patients with acute severe asthma. |
| [1629507](https://pubmed.ncbi.nlm.nih.gov/1629507/) | 1992 | RCT | J Allergy Clin Immunol | Inhaled budesonide vs terbutaline on airway inflammation and lung function in 14 adults with newly diagnosed asthma. |
| [12061354](https://pubmed.ncbi.nlm.nih.gov/12061354/) | 2002 | Cohort | Acta Paediatr | Central airway stenosis (vascular rings, subglottic and tracheal stenosis) in 14 school-aged children, with differential diagnosis from asthma. |
| [1620986](https://pubmed.ncbi.nlm.nih.gov/1620986/) | 1992 | Cohort | Respiration | Abnormal respiratory impedance in 33 chronic bronchitis patients, acutely reversed by inhaled terbutaline. |
| [42303000](https://pubmed.ncbi.nlm.nih.gov/42303000/) | 2026 | Cohort | Respir Med | Long-term treatment of infants with post-infectious bronchiolitis obliterans: symptoms, lung function and imaging. |
| [6314736](https://pubmed.ncbi.nlm.nih.gov/6314736/) | 1983 | Experimental / clinical | Acta Otolaryngol Suppl | β-adrenergic stimulant enhanced ciliary beating; terbutaline aerosol evaluated in chronic sinusitis. |
| [8327281](https://pubmed.ncbi.nlm.nih.gov/8327281/) | 1993 | Methodology | Pediatr Pulmonol | Nonlinear analysis of flow-volume plots in intubated premature infants after terbutaline. |
| [11813927](https://pubmed.ncbi.nlm.nih.gov/11813927/) | 2001 | Case series | Cardiol Young | Oral terbutaline in fetal complete heart block (not a respiratory condition). |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2578417 | Bricanyl Turbuhaler | Terbutaline sulphate | Powder for inhalation, 200 mcg per dose (equivale… | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-terbutaline-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for terbutaline (listed in the United States as terbutaline sulfate). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Oral administration of 5-mg terbutaline sulfate tablets or 5 mg terbutaline sulfate in solution in 17 healthy, adult, male subjects, resulted in mean (SD) peak plasma terbutaline concentration of 8.3 ng/mL and 8.6 ng/mL, which were observed at median (range) times of 2 (1 to 3) and 1.5 (0.5 to 3.0) hours after dosing. The mean (SD) AUC(0 to 48) values were 54.6 hr∙ng/mL and 53.1 hr∙ng/mL, and corresponded to a bioavailability of 103% for the tablet relative to the solution." |

Source: [DailyMed: terbutaline sulfate prescribing information, Amneal Pharmaceuticals of New York LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=382dcebb-6e41-4335-818d-b5822e3fb884), label version 2025-07-29; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-terbutaline-1 -->

<!-- review:begin nz-lsmpc-20261225-terbutaline-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Bricanyl Turbuhaler, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Relief of bronchospasm occurring in bronchial asthma, bronchitis and other bronchopulmonary conditions where bronchospasm is a complicating factor.
> Acute prophylaxis in situations known to induce bronchospasm, e.g. exercise- induced asthma.

Source: [Bricanyl Turbuhaler — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/b/Bricanylturb.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2578417; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-terbutaline-1 -->

## Safety Considerations

- **Conditions flagged as cautions or contraindications in reference data** (not label text): hypertension and hypertensive disorders, epilepsy, hyperglycaemia, diabetes mellitus and diabetic ketoacidosis, potassium deficiency, hyperthyroidism (Graves disease, thyrotoxicosis), coronary artery disease and myocardial ischaemia, heart conduction disease, sudden cardiac arrest, pulmonary oedema, respiratory failure, and placental abruption.
- **Drug Interactions**: 407 interactions were recorded. Those listed include:
  - Moderate: epinephrine, clarithromycin, and several antidiabetic agents (acarbose, alogliptin, pioglitazone, canagliflozin, chlorpropamide, albiglutide).
  - Moderate: laxatives and bowel-preparation agents (bisacodyl, picosulfuric acid, polyethylene glycol with electrolytes), plus loperamide, famotidine and isometheptene.
  - Minor: corticosteroids (hydrocortisone, dexamethasone, budesonide, betamethasone, triamcinolone, beclomethasone).

Please refer to the package insert for full warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a computational score alone. No retrieved study directly addresses respiratory malformation, and the only registered trial is a general paediatric pharmacokinetics study. Pharmacologically, any benefit would be limited to symptom relief, not correction of the malformation.

**To proceed, the following is needed:**
- Direct clinical or preclinical evidence of terbutaline benefit in respiratory malformation, for example symptomatic airway obstruction in affected patients
- Mechanism of action data and a clearer rationale for the prediction
- Package insert warnings and contraindications for the New Zealand product
- A safety assessment for the paediatric and cardiovascular populations most likely to be involved

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "However, the evidence is mostly indirect, the use overlaps the existing indications, and the only New Zealand authorization is cancelled" | No longer present after the report was regenerated (2026-11-12: the report was regenerated in 2026-11 and no longer contains this statement; was: Corrected) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: terbutaline sulfate prescribing information, Chartwell RX, LLC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=859267c6-3d14-4123-9b9d-4fc248f09726) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: terbutaline sulfate prescribing information, Amneal Pharmaceuticals of New York LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=382dcebb-6e41-4335-818d-b5822e3fb884) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Bricanyl Turbuhaler added as a quotation | Added a sourced section | [Bricanyl Turbuhaler — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/b/Bricanylturb.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

